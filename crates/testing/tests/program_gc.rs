use bytes::Bytes;
use spacetimedb::config::{CertificateAuthority, ModuleHttpConfig, V8Config, WasmConfig};
use spacetimedb::db;
use spacetimedb::db::persistence::DurabilityConfig;
use spacetimedb::host::DiskStorage;
use spacetimedb::messages::control_db::HostType;
use spacetimedb::util::jobs::JobCores;
use spacetimedb_client_api::routes::subscribe::WebSocketOptions;
use spacetimedb_client_api::{
    ControlStateReadAccess as _, ControlStateWriteAccess as _, DatabaseDef, NodeDelegate as _,
};
use spacetimedb_lib::{hash_bytes, Identity};
use spacetimedb_paths::cli::{PrivKeyPath, PubKeyPath};
use spacetimedb_paths::standalone::StandaloneDataDirExt;
use spacetimedb_paths::{server::ServerDataDir, FromPathUnchecked};
use spacetimedb_schema::auto_migrate::MigrationPolicy;
use spacetimedb_standalone::{StandaloneEnv, StandaloneOptions};
use spacetimedb_testing::modules::{start_runtime, CompilationMode, CompiledModule};
use std::fs;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn ping(addr: std::net::SocketAddr) -> anyhow::Result<()> {
    let mut connection = TcpStream::connect(addr).await?;
    connection
        .write_all(b"GET /v1/ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut response = String::new();
    connection.read_to_string(&mut response).await?;
    anyhow::ensure!(response.starts_with("HTTP/1.1 200 "), "{response}");
    Ok(())
}

async fn publish(env: &StandaloneEnv, id: Identity, program_bytes: Bytes) -> anyhow::Result<()> {
    let spec = DatabaseDef {
        database_identity: id,
        program_bytes,
        num_replicas: None,
        host_type: HostType::Wasm,
        parent: None,
        organization: None,
    };
    if let Some(result) = env
        .publish_database(&Identity::ZERO, spec, MigrationPolicy::Compatible, Default::default())
        .await?
    {
        assert!(result.was_successful(), "{result:?}");
    }
    Ok(())
}

#[test]
fn program_gc() -> anyhow::Result<()> {
    let a = CompiledModule::compile("recovery-test", CompilationMode::Debug).program_bytes();
    let variant = |program: &Bytes| {
        let mut bytes = program.to_vec();
        bytes.extend_from_slice(&[0, 1, 0]); // empty custom section
        Bytes::from(bytes)
    };
    let b = variant(&a);
    let cold_program = variant(&b);
    let incoming = variant(&cold_program);
    start_runtime().block_on(async move {
        let temp = tempfile::tempdir()?;
        let keys = temp.path().join("keys");
        std::fs::create_dir(&keys)?;
        let ca = CertificateAuthority {
            jwt_pub_key_path: PubKeyPath(keys.join("public")),
            jwt_priv_key_path: PrivKeyPath(keys.join("private")),
        };
        let data_dir = Arc::new(ServerDataDir::from_path_unchecked(temp.path().join("data")));
        data_dir.create()?;
        let config = StandaloneOptions {
            db_config: db::Config {
                storage: db::Storage::Disk,
                page_pool_max_size: None,
            },
            durability: DurabilityConfig::default(),
            file_store: Default::default(),
            websocket: WebSocketOptions::default(),
            module_http: ModuleHttpConfig::default(),
            wasm: WasmConfig::default(),
            v8: V8Config::default(),
        };
        let start = || StandaloneEnv::init(config.clone(), &ca, data_dir.clone(), JobCores::without_pinned_cores());
        let env = start().await?;
        env.configure_idc(0)?;
        let store = DiskStorage::new(data_dir.program_bytes().0).await?;
        let cache = |bytes: &Bytes| {
            data_dir
                .wasmtime_cache()
                .0
                .join("programs")
                .join(hash_bytes(bytes).to_string())
        };
        let check = async |bytes: &Bytes, present: bool| -> anyhow::Result<()> {
            let stored = store.get(&hash_bytes(bytes)).await?;
            if present {
                assert_eq!(stored.as_deref(), Some(bytes.as_ref()));
                let mut files = Vec::new();
                for compiler in fs::read_dir(cache(bytes).join("modules"))? {
                    for file in fs::read_dir(compiler?.path())? {
                        let file = file?;
                        if file.file_type()?.is_file() && file.path().extension().is_none() {
                            files.push(file.path());
                        }
                    }
                }
                assert!(!files.is_empty());
            } else {
                assert!(stored.is_none());
                assert!(!cache(bytes).try_exists()?);
            }
            Ok(())
        };
        let [first, second, third] = [1, 2, 3].map(|n| Identity::from_byte_array([n; 32]));
        publish(&env, first, a.clone()).await?;
        publish(&env, second, b.clone()).await?;
        env.delete_database(&Identity::ZERO, &first).await?;
        check(&a, false).await?;
        check(&b, true).await?;

        publish(&env, first, b.clone()).await?;
        env.delete_database(&Identity::ZERO, &second).await?;
        check(&b, true).await?;
        tokio::try_join!(
            env.delete_database(&Identity::ZERO, &first),
            publish(&env, third, b.clone())
        )?;
        check(&b, true).await?;

        // The committed hash now differs from the bootstrap binding.
        publish(&env, third, a.clone()).await?;
        store.put(&a).await?;
        let id = env.get_database_by_identity(&third).await?.unwrap().id;
        // Restart with seven disk replicas, including a migrated one.
        let cold = [4, 5, 6, 7, 8, 9].map(|n| Identity::from_byte_array([n; 32]));
        for identity in cold {
            publish(&env, identity, b.clone()).await?;
            if identity == cold[5] {
                // Only cold replay can discover this hash, which differs from its bootstrap.
                publish(&env, identity, cold_program.clone()).await?;
                store.put(&cold_program).await?;
            }
            let db = env.get_database_by_identity(&identity).await?.unwrap();
            let host = env.leader(db.id).await?.module().await?;
            host.exit().await;
            host.relational_db().shutdown().await;
        }
        let module = env.leader(id).await?.module().await?;
        module.exit().await;
        module.relational_db().shutdown().await;
        drop(module);
        drop(env);

        // An in-memory start sees empty history for the disk replica. Its
        // bootstrap is B, but the disk commit still needs A and its cache.
        let mut memory = config.clone();
        memory.db_config.storage = db::Storage::Memory;
        let env = StandaloneEnv::init(memory, &ca, data_dir.clone(), JobCores::without_pinned_cores()).await?;
        env.clone().collect_startup_programs().await;
        check(&a, true).await?;
        check(&b, true).await?;
        env.configure_idc(0)?;
        publish(&env, first, b.clone()).await?;
        env.delete_database(&Identity::ZERO, &first).await?;
        check(&a, true).await?;
        drop(env);

        let orphan = Bytes::from_static(b"orphan");
        store.put(&orphan).await?;
        fs::create_dir_all(cache(&orphan))?;
        fs::write(cache(&orphan).join("unused"), b"stale")?;
        // This orphan becomes a publication while collection has the exclusive gate.
        store.put(&incoming).await?;
        let env = start().await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        env.configure_idc(listener.local_addr()?.port())?;
        assert!(store.get(&hash_bytes(&orphan)).await?.is_some());
        let live = env.leader(id).await?.module().await?;
        let first_cold = env
            .get_replicas()
            .await?
            .into_iter()
            .find(|replica| replica.database_id != id)
            .unwrap()
            .database_id;
        // The raced open must leave the migrated replica cold for read-only replay.
        assert_ne!(first_cold, env.get_database_by_identity(&cold[5]).await?.unwrap().id);
        let addr = listener.local_addr()?;
        let (ready, mut answered) = tokio::sync::mpsc::unbounded_channel();
        let app =
            spacetimedb_client_api::routes::router(&env, Default::default(), Default::default(), axum::Router::new())
                .with_state(env.clone())
                .layer(axum::middleware::map_response(
                    move |response: axum::response::Response| {
                        ready.send(response.status()).unwrap();
                        async move { response }
                    },
                ));
        let (paused, inspecting) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        let (finished, done) = tokio::sync::oneshot::channel();
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let collect = env.clone().collect_startup_programs();
        let server = tokio::spawn(spacetimedb_standalone::subcommands::start::serve_http(
            listener,
            app,
            async move {
                let _ = shutdown.await;
            },
            async move {
                assert_eq!(answered.try_recv().unwrap(), axum::http::StatusCode::OK);
                let mut sweep = std::pin::pin!(collect);
                assert!(futures::poll!(&mut sweep).is_pending());
                paused.send(()).unwrap();
                resumed.await.unwrap();
                sweep.await;
                finished.send(()).unwrap();
            },
        ));
        inspecting.await?;
        let mut publication = std::pin::pin!(publish(&env, first, incoming.clone()));
        assert!(futures::poll!(&mut publication).is_pending());
        ping(addr).await?;
        // The first cold inspection stays suspended until the real open finishes.
        // Holding either the host or disk lock across replay would fail the open.
        let opened = env.leader(first_cold).await?.module().await?;
        let committed = opened.relational_db().program()?.unwrap().hash;
        assert!(store.get(&hash_bytes(&orphan)).await?.is_some());
        resume.send(()).unwrap();
        let (collected, published) = tokio::join!(done, publication);
        collected?;
        published?;
        assert_eq!(opened.relational_db().program()?.unwrap().hash, committed);
        drop(opened);
        stop.send(()).unwrap();
        server.await??;
        assert_eq!(live.relational_db().program()?.unwrap().hash, hash_bytes(&a));
        drop(live);
        check(&incoming, true).await?;
        check(&cold_program, true).await?;
        check(&orphan, false).await?;
        check(&a, true).await?;
        check(&b, true).await?;
        for identity in cold {
            env.delete_database(&Identity::ZERO, &identity).await?;
        }
        env.delete_database(&Identity::ZERO, &third).await?;
        check(&a, false).await?;
        check(&b, false).await?;
        env.delete_database(&Identity::ZERO, &first).await?;
        Ok(())
    })
}
