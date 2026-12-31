use futures::FutureExt as _;
use spacetimedb::config::{CertificateAuthority, ModuleHttpConfig, V8Config, WasmConfig};
use spacetimedb::db;
use spacetimedb::db::persistence::DurabilityConfig;
use spacetimedb::host::FunctionArgs;
use spacetimedb::messages::control_db::HostType;
use spacetimedb::util::jobs::JobCores;
use spacetimedb_client_api::auth::SpacetimeAuth;
use spacetimedb_client_api::routes::subscribe::generate_random_connection_id;
use spacetimedb_client_api::routes::subscribe::WebSocketOptions;
use spacetimedb_client_api::{
    ControlStateReadAccess as _, ControlStateWriteAccess as _, DatabaseDef, NodeDelegate as _,
};
use spacetimedb_datastore::execution_context::Workload;
use spacetimedb_lib::environment::{EnvironmentRemove, EnvironmentUpdate};
use spacetimedb_lib::identity::AuthCtx;
use spacetimedb_lib::{scheduler::ScheduleAt, AlgebraicValue, Identity, Timestamp};
use spacetimedb_paths::cli::{PrivKeyPath, PubKeyPath};
use spacetimedb_paths::{server::ServerDataDir, FromPathUnchecked};
use spacetimedb_schema::auto_migrate::MigrationPolicy;
use spacetimedb_standalone::{StandaloneEnv, StandaloneOptions};
use spacetimedb_testing::modules::{start_runtime, CompilationMode, CompiledModule};
use std::sync::Arc;

async fn events(env: &StandaloneEnv, id: u64) -> anyhow::Result<String> {
    let module = env.leader(id).await?.module().await?;
    let value = module
        .call_procedure(Identity::ZERO, None, None, "events", FunctionArgs::Nullary, true)
        .await
        .result?
        .return_val;
    let AlgebraicValue::String(events) = value else {
        panic!("expected the event log")
    };
    Ok(events.into())
}

#[test]
#[serial_test::serial]
fn reopened_commits_once_before_disconnect_and_scheduled_work() -> anyhow::Result<()> {
    run_recovery(false)
}

#[test]
#[serial_test::serial]
fn publish_repairs_a_persistently_failing_reopen() -> anyhow::Result<()> {
    run_recovery(true)
}

async fn check_sql_protection(env: &StandaloneEnv, id: u64) -> anyhow::Result<()> {
    let module = env.leader(id).await?.module().await?;
    let run = |sql: &'static str| {
        let db = module.relational_db().clone();
        async move {
            spacetimedb::sql::execute::run(
                db,
                sql.into(),
                AuthCtx::new(Identity::ZERO, Identity::ZERO),
                None,
                None,
                &mut Vec::new(),
            )
            .await
        }
    };
    for sql in [
        "DELETE FROM st_var WHERE name = 'recovery_generation'",
        "DELETE FROM st_var",
        "UPDATE st_var SET name = 'row_limit' WHERE name = 'recovery_generation'",
        "UPDATE st_var SET name = 'recovery_generation'",
        "SET recovery_generation = 90",
    ] {
        assert!(run(sql).await.is_err(), "accepted {sql}");
    }
    run("SET row_limit = 5").await?;
    run("DELETE FROM st_var WHERE name = 'row_limit'").await?;
    Ok(())
}

fn run_recovery(repair: bool) -> anyhow::Result<()> {
    let compiled = CompiledModule::compile("recovery-test", CompilationMode::Debug);
    let bytes = compiled.program_bytes();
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
        let mut env =
            Some(StandaloneEnv::init(config.clone(), &ca, data_dir.clone(), JobCores::without_pinned_cores()).await?);
        // This in-process test does not run an HTTP listener.
        env.as_ref().unwrap().configure_idc(0)?;
        let run = std::panic::AssertUnwindSafe(async {
            let spec = |program_bytes| DatabaseDef {
                database_identity: Identity::ZERO,
                program_bytes,
                num_replicas: None,
                host_type: HostType::Wasm,
                parent: None,
                organization: None,
            };
            let server = env.as_ref().unwrap();
            assert!(server
                .publish_database(
                    &Identity::ZERO,
                    spec(bytes.clone()),
                    MigrationPolicy::Compatible,
                    Default::default()
                )
                .await?
                .is_none());
            let id = server.get_database_by_identity(&Identity::ZERO).await?.unwrap().id;
            assert_eq!(events(server, id).await?, "");
            let module = server.leader(id).await?.module().await?;
            assert!(module
                .call_reducer(Identity::ZERO, None, None, None, None, "trap", FunctionArgs::Nullary)
                .await?
                .is_err());
            assert_eq!(events(server, id).await?, "");
            drop(module);

            // Change the hash with an empty Wasm custom section.
            let mut updated = bytes.to_vec();
            updated.extend_from_slice(&[0, 1, 0]);
            assert!(server
                .publish_database(
                    &Identity::ZERO,
                    spec(updated.into()),
                    MigrationPolicy::Compatible,
                    if repair {
                        EnvironmentUpdate {
                            values: [("FAIL_RECOVERY".into(), "yes".into())].into(),
                            ..Default::default()
                        }
                    } else {
                        Default::default()
                    }
                )
                .await?
                .unwrap()
                .was_successful());
            assert_eq!(events(server, id).await?, "");

            let module = server.leader(id).await?.module().await?;
            let auth = SpacetimeAuth::alloc(server).await.unwrap();
            module
                .call_identity_connected(auth.into(), generate_random_connection_id())
                .await?;
            // Seed overdue work without notifying the old scheduler.
            let db = module.relational_db();
            db.with_auto_commit(Workload::Internal, |tx| {
                let table = db.table_id_from_name_mut(tx, "pending")?.unwrap();
                tx.insert_via_serialize_bsatn(table, &(1u64, ScheduleAt::Time(Timestamp::now())))?;
                anyhow::Ok(())
            })?;
            drop(module);

            check_sql_protection(server, id).await?;
            for (index, expected) in [
                "reopen-1,disconnect,scheduled",
                "reopen-1,disconnect,scheduled,reopen-2",
            ]
            .into_iter()
            .enumerate()
            {
                let module = env.as_ref().unwrap().leader(id).await?.module().await?;
                module.exit().await;
                module.relational_db().shutdown().await;
                drop(module);
                drop(env.take());
                env = Some(
                    StandaloneEnv::init(config.clone(), &ca, data_dir.clone(), JobCores::without_pinned_cores())
                        .await?,
                );
                let server = env.as_ref().unwrap();
                server.configure_idc(0)?;
                if repair && index == 0 {
                    let error = events(server, id).await.unwrap_err();
                    let launch = error
                        .downcast_ref::<spacetimedb_standalone::GetLeaderHostError>()
                        .unwrap();
                    let spacetimedb_standalone::GetLeaderHostError::LaunchError { source } = launch else {
                        panic!("unexpected failure: {error:#}");
                    };
                    let failed = source
                        .downcast_ref::<spacetimedb::host::module_host::RecoveryFailed>()
                        .unwrap();
                    assert_eq!(failed.generation, 1);
                    let result = server
                        .publish_database(
                            &Identity::ZERO,
                            spec(bytes.clone()),
                            MigrationPolicy::Compatible,
                            EnvironmentUpdate {
                                remove: EnvironmentRemove::All,
                                ..Default::default()
                            },
                        )
                        .await?
                        .unwrap();
                    assert!(result.was_successful(), "{result:?}");
                }
                // The second restart has no clients or scheduled work.
                let observed = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                    loop {
                        let observed = events(server, id).await?;
                        if observed != "reopen-1,disconnect" {
                            return anyhow::Ok(observed);
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await??;
                assert_eq!(observed, expected);
                assert_eq!(events(server, id).await?, expected);
                check_sql_protection(server, id).await?;
            }
            anyhow::Ok(())
        })
        .catch_unwind()
        .await;
        if let Some(env) = &env {
            env.delete_database(&Identity::ZERO, &Identity::ZERO).await?;
        }
        match run {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}
