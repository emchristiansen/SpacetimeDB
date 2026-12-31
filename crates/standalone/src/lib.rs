mod control_db;
mod database_lifecycle;
mod program_gc;
pub mod subcommands;
pub mod util;
pub mod version;

use crate::control_db::ControlDb;
use crate::subcommands::{extract_schema, start};
use anyhow::Context as _;
use async_trait::async_trait;
use clap::{ArgMatches, Command};
use http::StatusCode;
use spacetimedb::client::ClientActorIndex;
use spacetimedb::config::{CertificateAuthority, MetadataFile, ModuleHttpConfig, V8Config, WasmConfig};
use spacetimedb::db;
use spacetimedb::db::persistence::{DurabilityConfig, FileStoreConfig, LocalPersistenceProvider};
use spacetimedb::energy::{EnergyBalance, EnergyQuanta, NullEnergyMonitor};
use spacetimedb::host::module_host::UpdateEnvironmentResult;
use spacetimedb::host::{
    DiskStorage, HostController, HostRuntimeConfig, IdcConfig, MigratePlanResult, UpdateDatabaseResult,
};
use spacetimedb::identity::{AuthCtx, Identity};
use spacetimedb::messages::control_db::{Database, HostType, Node, Replica};
use spacetimedb::metrics::ENGINE_METRICS;
use spacetimedb::subscription::row_list_builder_pool::BsatnRowListBuilderPool;
use spacetimedb::util::jobs::JobCores;
use spacetimedb::worker_metrics::WORKER_METRICS;
use spacetimedb_client_api::auth::{self, LOCALHOST};
use spacetimedb_client_api::routes::subscribe::{HasWebSocketOptions, WebSocketOptions};
use spacetimedb_client_api::{ControlStateReadAccess, DatabaseResetDef, Host, NodeDelegate};
use spacetimedb_client_api_messages::name::{
    DatabaseName, DomainName, InsertDomainResult, RegisterTldResult, SetDomainsResult, Tld,
};
use spacetimedb_datastore::db_metrics::data_size::DATA_SIZE_METRICS;
use spacetimedb_datastore::db_metrics::DB_METRICS;
use spacetimedb_datastore::traits::Program;
use spacetimedb_lib::environment::{EnvironmentMap, EnvironmentUpdate};
use spacetimedb_lib::Hash;
use spacetimedb_paths::server::{ModuleLogsDir, PidFile, ReplicaDir, ServerDataDir};
use spacetimedb_paths::standalone::StandaloneDataDirExt;
use spacetimedb_schema::auto_migrate::{MigrationPolicy, PrettyPrintStyle};
use spacetimedb_table::page_pool::PagePool;
use spacetimedb_table::tiered::{metrics::CacheTier, BackingStore, ByteBudget, ByteBudgetConfig, TieredStorageConfig};
use std::sync::Arc;
use std::time::Duration;

fn open_table_storage(
    dir: spacetimedb_paths::server::ReplicaDir,
    page_pool: PagePool,
) -> std::io::Result<TieredStorageConfig> {
    let object_store = spacetimedb_tiered_storage::DiskStorage::open(dir.tables(), page_pool.clone())?;
    // Standalone still uses an unlimited memory budget. Per-database limits
    // are not wired into `resident_budget` yet.
    let mut config = TieredStorageConfig::new_for_memory_database(page_pool);
    config.local_store = BackingStore {
        object_store: Box::new(object_store),
        budget: ByteBudget::new(ByteBudgetConfig {
            tier: CacheTier::Disk,
            ..ByteBudgetConfig::unlimited()
        })
        .unwrap(),
    };
    Ok(config)
}

pub use spacetimedb_client_api::routes::subscribe::{BIN_PROTOCOL, TEXT_PROTOCOL};

#[derive(Clone)]
pub struct StandaloneOptions {
    pub db_config: db::Config,
    pub durability: DurabilityConfig,
    pub file_store: FileStoreConfig,
    pub websocket: WebSocketOptions,
    pub module_http: ModuleHttpConfig,
    pub wasm: WasmConfig,
    pub v8: V8Config,
}

pub struct StandaloneEnv {
    #[cfg(test)]
    reset_after_shutdown: std::sync::OnceLock<tokio::sync::Barrier>,
    control_db: ControlDb,
    lifecycle: Arc<database_lifecycle::DatabaseLifecycle>,
    rejection_gate: Arc<std::sync::RwLock<()>>,
    program_store: Arc<DiskStorage>,
    program_gc: Arc<program_gc::ProgramGc>,
    host_controller: HostController,
    client_actor_index: ClientActorIndex,
    metrics_registry: prometheus::Registry,
    _pid_file: PidFile,
    auth_provider: Arc<auth::DefaultJwtAuthProvider>,
    websocket_options: WebSocketOptions,
}

impl StandaloneEnv {
    pub async fn init(
        config: StandaloneOptions,
        certs: &CertificateAuthority,
        data_dir: Arc<ServerDataDir>,
        db_cores: JobCores,
    ) -> anyhow::Result<Arc<Self>> {
        let _pid_file = data_dir.pid_file()?;
        let meta_path = data_dir.metadata_toml();
        let mut meta = MetadataFile::new("standalone");
        if let Some(existing_meta) = MetadataFile::read(&meta_path).context("failed reading metadata.toml")? {
            meta = existing_meta.check_compatibility_and_update(meta, meta_path.as_ref())?;
        }
        meta.write(&meta_path).context("failed writing metadata.toml")?;

        let control_db = ControlDb::new(&data_dir.control_db()).context("failed to initialize control db")?;
        let energy_monitor = Arc::new(NullEnergyMonitor);
        let program_store = Arc::new(DiskStorage::new(data_dir.program_bytes().0).await?);

        let page_pool = PagePool::new(config.db_config.page_pool_max_size);
        let persistence_provider = Arc::new(
            LocalPersistenceProvider::new(data_dir.clone(), page_pool.clone())
                .with_durability_config(config.durability)
                .with_table_storage(open_table_storage)
                .with_file_store_config(config.file_store),
        );
        let replicas = control_db.clone();
        let lifecycle = Arc::new(database_lifecycle::DatabaseLifecycle::default());
        let launches = lifecycle.clone();
        let host_controller = HostController::new(
            data_dir,
            config.db_config,
            HostRuntimeConfig::new(config.wasm, config.v8, config.module_http),
            program_store.clone(),
            energy_monitor,
            Arc::new(()),
            persistence_provider,
            page_pool,
            db_cores,
        )
        .with_standalone_metrics()
        .with_initial_environment_source(Arc::new(control_db.clone()))
        .with_replica_check(move |id| {
            anyhow::ensure!(!launches.is_resetting(id), "replica {id} is being reset");
            Ok(replicas.get_replica_by_id(id)?.is_some())
        });
        let program_gc = Arc::new(program_gc::ProgramGc::new(config.db_config.storage));
        let client_actor_index = ClientActorIndex::new();
        let jwt_keys = certs.get_or_create_keys()?;

        let auth_env = auth::default_auth_environment(jwt_keys, LOCALHOST.into());

        let metrics_registry = prometheus::Registry::new();
        metrics_registry.register(Box::new(&*WORKER_METRICS)).unwrap();
        metrics_registry.register(Box::new(&*ENGINE_METRICS)).unwrap();
        metrics_registry.register(Box::new(&*DB_METRICS)).unwrap();
        metrics_registry.register(Box::new(&*DATA_SIZE_METRICS)).unwrap();

        Ok(Arc::new(Self {
            #[cfg(test)]
            reset_after_shutdown: Default::default(),
            control_db,
            lifecycle,
            rejection_gate: Arc::default(),
            program_store,
            program_gc,
            host_controller,
            client_actor_index,
            metrics_registry,
            _pid_file,
            auth_provider: Arc::new(auth_env),
            websocket_options: config.websocket,
        }))
    }

    /// Run after the HTTP server answers its readiness request.
    pub async fn collect_startup_programs(self: Arc<Self>) {
        if let Err(error) = self
            .program_gc
            .collect(
                program_gc::Collection::Startup,
                &self.control_db,
                &self.host_controller,
                &self.program_store,
            )
            .await
        {
            log::warn!("skipping incomplete startup program collection: {error:#}");
        }
    }

    pub fn data_dir(&self) -> &Arc<ServerDataDir> {
        &self.host_controller.data_dir
    }

    pub fn page_pool(&self) -> &PagePool {
        &self.host_controller.page_pool
    }

    pub fn bsatn_rlb_pool(&self) -> &BsatnRowListBuilderPool {
        &self.host_controller.bsatn_rlb_pool
    }

    pub fn configure_idc(&self, http_port: u16) -> anyhow::Result<()> {
        self.host_controller.set_idc_config(IdcConfig {
            http_port,
            token_signer: self.auth_provider.clone(),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GetLeaderHostError {
    #[error("database does not exist")]
    NoSuchDatabase,
    #[error("replica does not exist")]
    NoSuchReplica,
    #[error("error starting database: {source:#}")]
    LaunchError { source: anyhow::Error },
    #[error("error accessing controldb: {0:#}")]
    Control(#[from] control_db::Error),
}

impl spacetimedb_client_api::MaybeMisdirected for GetLeaderHostError {
    fn is_misdirected(&self) -> bool {
        matches!(self, Self::NoSuchDatabase | Self::NoSuchReplica)
    }
}

impl From<GetLeaderHostError> for axum::response::ErrorResponse {
    fn from(e: GetLeaderHostError) -> Self {
        let status = match e {
            GetLeaderHostError::NoSuchDatabase | GetLeaderHostError::NoSuchReplica => StatusCode::NOT_FOUND,
            GetLeaderHostError::LaunchError { .. } | GetLeaderHostError::Control { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };

        Self::from((status, e.to_string()))
    }
}

#[async_trait]
impl NodeDelegate for StandaloneEnv {
    type JwtAuthProviderT = auth::DefaultJwtAuthProvider;
    type GetLeaderHostError = GetLeaderHostError;

    fn gather_metrics(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.metrics_registry.gather()
    }

    fn client_actor_index(&self) -> &ClientActorIndex {
        &self.client_actor_index
    }

    fn rejection_recorder(&self, identity: Identity) -> spacetimedb_client_api::RejectionRecorder {
        let control_db = self.control_db.clone();
        let gate = self.rejection_gate.clone();
        // A retained name can resolve even while the database is absent.
        let id = control_db
            .get_database_by_identity(&identity)
            .ok()
            .flatten()
            .map(|db| db.id);
        Box::new(move |cause| {
            let Some(id) = id else { return };
            // Unmapping must not interleave the generation check and the counter increment.
            let _guard = gate.read().unwrap();
            if matches!(control_db.get_database_by_identity(&identity), Ok(Some(db)) if db.id == id) {
                spacetimedb::worker_metrics::record_client_rejection(identity, cause);
            }
        })
    }

    fn jwt_auth_provider(&self) -> &Self::JwtAuthProviderT {
        &self.auth_provider
    }

    async fn leader(&self, database_id: u64) -> Result<Host, Self::GetLeaderHostError> {
        let Some(leader) = self.control_db.get_leader_replica_by_database(database_id) else {
            return Err(GetLeaderHostError::NoSuchReplica);
        };

        let Some(database) = self.control_db.get_database_by_id(database_id)? else {
            return Err(GetLeaderHostError::NoSuchDatabase);
        };

        self.host_controller
            .get_or_launch_module_host(database, leader.id)
            .await
            .map_err(|source| GetLeaderHostError::LaunchError { source })?;

        Ok(Host::new(leader.id, self.host_controller.clone()))
    }

    fn module_logs_dir(&self, replica_id: u64) -> ModuleLogsDir {
        self.data_dir().replica(replica_id).module_logs()
    }
}

#[async_trait]
impl spacetimedb_client_api::ControlStateReadAccess for StandaloneEnv {
    // Nodes
    async fn get_node_id(&self) -> Option<u64> {
        Some(0)
    }

    async fn get_node_by_id(&self, node_id: u64) -> anyhow::Result<Option<Node>> {
        if node_id == 0 {
            return Ok(Some(Node {
                id: 0,
                unschedulable: false,
                advertise_addr: Some("node:80".to_owned()),
                pg_addr: Some("node:5432".to_owned()),
            }));
        }
        Ok(None)
    }

    async fn get_nodes(&self) -> anyhow::Result<Vec<Node>> {
        Ok(vec![self.get_node_by_id(0).await?.unwrap()])
    }

    // Databases
    async fn get_database_by_id(&self, id: u64) -> anyhow::Result<Option<Database>> {
        Ok(self.control_db.get_database_by_id(id)?)
    }

    async fn get_database_by_identity(&self, database_identity: &Identity) -> anyhow::Result<Option<Database>> {
        Ok(self.control_db.get_database_by_identity(database_identity)?)
    }

    async fn get_databases(&self) -> anyhow::Result<Vec<Database>> {
        Ok(self.control_db.get_databases()?)
    }

    // Replicas
    async fn get_replica_by_id(&self, id: u64) -> anyhow::Result<Option<Replica>> {
        Ok(self.control_db.get_replica_by_id(id)?)
    }

    async fn get_replicas(&self) -> anyhow::Result<Vec<Replica>> {
        Ok(self.control_db.get_replicas()?)
    }

    async fn get_leader_replica_by_database(&self, database_id: u64) -> Option<Replica> {
        self.control_db.get_leader_replica_by_database(database_id)
    }
    // Energy
    async fn get_energy_balance(&self, identity: &Identity) -> anyhow::Result<Option<EnergyBalance>> {
        Ok(self.control_db.get_energy_balance(identity)?)
    }

    // DNS
    async fn lookup_database_identity(&self, domain: &str) -> anyhow::Result<Option<Identity>> {
        Ok(self.control_db.spacetime_dns(domain)?)
    }

    async fn reverse_lookup(&self, database_identity: &Identity) -> anyhow::Result<Vec<DomainName>> {
        Ok(self.control_db.spacetime_reverse_dns(database_identity)?)
    }

    async fn lookup_namespace_owner(&self, name: &str) -> anyhow::Result<Option<Identity>> {
        let name: DatabaseName = name.parse()?;
        Ok(self.control_db.spacetime_lookup_tld(Tld::from(name))?)
    }

    async fn is_database_locked(&self, database_identity: &Identity) -> anyhow::Result<bool> {
        Ok(self.control_db.is_database_locked(database_identity)?)
    }
}

#[async_trait]
impl spacetimedb_client_api::ControlStateWriteAccess for StandaloneEnv {
    async fn publish_database(
        &self,
        publisher: &Identity,
        spec: spacetimedb_client_api::DatabaseDef,
        policy: MigrationPolicy,
        environment: EnvironmentUpdate,
    ) -> anyhow::Result<Option<UpdateDatabaseResult>> {
        let _reservation = self.lifecycle.reserve(spec.database_identity).await;
        let _programs = self.program_gc.gate.read().await;
        let existing_db = self.control_db.get_database_by_identity(&spec.database_identity)?;

        // standalone does not support replication.
        let num_replicas = 1;

        match existing_db {
            // The database does not already exist, so we'll create it.
            None => {
                anyhow::ensure!(!spec.program_bytes.is_empty(), "initial publication requires a module");
                let environment = environment.values;
                let program = Program::from_bytes(spec.host_type.into(), &spec.program_bytes[..]);

                let database = Database {
                    id: 0,
                    database_identity: spec.database_identity,
                    owner_identity: *publisher,
                    host_type: spec.host_type,
                    initial_program: program.hash,
                    bootstrap_generation: 0,
                };

                let _hash_for_assert = program.hash;

                // Instantiate a temporary database in order to check that the module is valid.
                // This will e.g. typecheck RLS filters.
                self.host_controller
                    .check_module_validity_with_environment(database.clone(), program, environment.clone())
                    .await?;

                let program_hash = self.program_store.put(&spec.program_bytes).await?;

                debug_assert_eq!(_hash_for_assert, program_hash);

                let (database, replica) =
                    self.control_db
                        .upsert_database_with_environment(database, None, environment, &[])?;
                // The leader nomination and input are durable already. If this
                // waiter is cancelled, ordinary lookup resumes the same input.
                self.on_insert_replica(&replica).await?;
                debug_assert_eq!(database.id, replica.database_id);

                Ok(None)
            }
            // The database already exists, so we'll try to update it.
            // If that fails, we'll keep the old one.
            Some(database) => {
                anyhow::ensure!(
                    database.owner_identity == *publisher,
                    "database ownership changed before publication"
                );
                let database_id = database.id;
                let database_identity = database.database_identity;

                // Resolving through leader() would reopen the stored program before we can replace it.
                let replica = self
                    .control_db
                    .get_leader_replica_by_database(database_id)
                    .ok_or(GetLeaderHostError::NoSuchReplica)?;
                self.program_gc.updating(replica.id);
                let leader = Host::new(replica.id, self.host_controller.clone());
                let update_result = leader
                    .update(
                        database,
                        spec.host_type,
                        spec.program_bytes.to_vec().into(),
                        policy,
                        environment,
                    )
                    .await?;
                if update_result.was_successful() {
                    self.scale_replicas(database_id, &database_identity, num_replicas)
                        .await?;
                }

                anyhow::Ok(Some(update_result))
            }
        }
    }

    async fn migrate_plan(
        &self,
        spec: spacetimedb_client_api::DatabaseDef,
        style: PrettyPrintStyle,
    ) -> anyhow::Result<MigratePlanResult> {
        let _programs = self.program_gc.gate.read().await;
        let existing_db = self.control_db.get_database_by_identity(&spec.database_identity)?;

        match existing_db {
            Some(db) => {
                let replica = self
                    .control_db
                    .get_leader_replica_by_database(db.id)
                    .ok_or(GetLeaderHostError::NoSuchReplica)?;
                self.host_controller
                    .migrate_plan(
                        db,
                        spec.host_type,
                        replica.id,
                        spec.program_bytes.to_vec().into(),
                        style,
                    )
                    .await
            }
            None => anyhow::bail!(
                "Database `{}` does not exist",
                spec.database_identity.to_abbreviated_hex()
            ),
        }
    }

    async fn delete_database(&self, caller_identity: &Identity, database_identity: &Identity) -> anyhow::Result<()> {
        let reservation = self.lifecycle.reserve(*database_identity).await;
        let gc = self.program_gc.clone();
        let programs = gc.gate.clone().read_owned().await;
        let storage = self.program_store.clone();
        let Some(database) = self.control_db.get_database_by_identity(database_identity)? else {
            return Ok(());
        };
        anyhow::ensure!(
            database.owner_identity == *caller_identity,
            "database ownership changed before deletion"
        );
        let replicas = self.control_db.get_replicas_by_database(database.id)?;
        {
            let _guard = self.rejection_gate.write().unwrap();
            if self.control_db.delete_database(database.id)?.is_none() {
                return Ok(());
            }
        }

        // No cancellation point between unmapping and transferring the reservation.
        // Only the request has a deadline: the old host may still be draining transactions.
        let control_db = self.control_db.clone();
        let controller = self.host_controller.clone();
        let retirement = tokio::spawn(async move {
            let _reservation = reservation;
            let mut removal = Ok(());
            for replica in replicas {
                control_db.delete_replica(replica.id)?;
                controller.exit_module_host(replica.id, Duration::MAX).await?;
                // Once all hosts stop, even a partial directory removal must leave metrics retired.
                removal = removal
                    .and(Self::remove_retired_replica(replica.id, controller.data_dir.replica(replica.id)).await);
            }
            drop(programs);
            let collected = gc
                .collect(program_gc::Collection::Retirement, &control_db, &controller, &storage)
                .await;
            removal.and(collected)
        });
        tokio::time::timeout(Duration::from_secs(60), retirement)
            .await
            .context("database retirement still in progress")??
    }

    async fn reset_database(
        &self,
        caller_identity: &Identity,
        spec: DatabaseResetDef,
        environment: EnvironmentMap,
    ) -> anyhow::Result<()> {
        let _reservation = self.lifecycle.reserve(spec.database_identity).await;
        let _programs = self.program_gc.gate.read().await;
        let previous = self
            .control_db
            .get_database_by_identity(&spec.database_identity)?
            .with_context(|| format!("Database `{}` does not exist", spec.database_identity))?;
        anyhow::ensure!(
            previous.owner_identity == *caller_identity,
            "database ownership changed before reset"
        );
        let previous = self.control_db.with_initialization_generation(previous)?;
        let mut database = previous.clone();
        let program = match spec.program_bytes {
            Some(bytes) => {
                let host_type = spec.host_type.unwrap_or(database.host_type);
                Program::from_bytes(host_type.into(), &bytes[..])
            }
            None => {
                // A reset without an artifact retains the currently committed
                // module, not the initial program or its old environment values.
                let module = self.leader(database.id).await?.module().await?;
                module
                    .relational_db()
                    .program()?
                    .context("database is not initialized")?
            }
        };
        database.host_type = HostType::from(program.kind);
        database.initial_program = program.hash;
        self.host_controller
            .check_module_validity_with_environment(database.clone(), program.clone(), environment.clone())
            .await?;
        let stored = self.program_store.put(&program.bytes).await?;
        anyhow::ensure!(stored == program.hash, "stored reset program changed");
        let previous_replicas = self.control_db.get_replicas_by_database(database.id)?;
        // Launch checks run under the host write lock, so shutdown drains earlier launches.
        // Reject later launches until the swap revokes the old IDs or reset aborts.
        let blocked = self.lifecycle.block_launches(&previous_replicas);
        for replica in &previous_replicas {
            self.on_delete_replica(replica.id).await?;
        }
        #[cfg(test)]
        if let Some(pause) = self.reset_after_shutdown.get() {
            pause.wait().await;
            pause.wait().await;
        }
        let (_, replica) = self.control_db.upsert_database_with_environment(
            database,
            Some(&previous),
            environment,
            &previous_replicas,
        )?;
        drop(blocked);
        self.on_insert_replica(&replica).await?;
        Ok(())
    }

    async fn add_energy(&self, identity: &Identity, amount: EnergyQuanta) -> anyhow::Result<()> {
        let balance = self
            .control_db
            .get_energy_balance(identity)?
            .unwrap_or(EnergyBalance::ZERO);

        let balance = balance.saturating_add_energy(amount);

        self.control_db.set_energy_balance(*identity, balance)?;
        Ok(())
    }
    async fn withdraw_energy(&self, _identity: &Identity, _amount: EnergyQuanta) -> anyhow::Result<()> {
        // The energy balance code is obsolete.
        Ok(())
    }

    async fn register_tld(&self, identity: &Identity, tld: Tld) -> anyhow::Result<RegisterTldResult> {
        Ok(self.control_db.spacetime_register_tld(tld, *identity)?)
    }

    async fn create_dns_record(
        &self,
        owner_identity: &Identity,
        domain: &DomainName,
        database_identity: &Identity,
    ) -> anyhow::Result<InsertDomainResult> {
        Ok(self
            .control_db
            .spacetime_insert_domain(database_identity, domain.clone(), *owner_identity, true)?)
    }

    async fn replace_dns_records(
        &self,
        database_identity: &Identity,
        owner_identity: &Identity,
        domain_names: &[DomainName],
    ) -> anyhow::Result<SetDomainsResult> {
        Ok(self
            .control_db
            .spacetime_replace_domains(database_identity, owner_identity, domain_names)?)
    }

    async fn set_database_lock(
        &self,
        _caller_identity: &Identity,
        database_identity: &Identity,
        locked: bool,
    ) -> anyhow::Result<()> {
        let Some(_database) = self.control_db.get_database_by_identity(database_identity)? else {
            anyhow::bail!("Database not found: {}", database_identity.to_abbreviated_hex());
        };
        self.control_db.set_database_lock(database_identity, locked)?;
        Ok(())
    }

    async fn update_environment(
        &self,
        publisher: &Identity,
        database_identity: &Identity,
        environment: EnvironmentUpdate,
        expected_module_hash: Hash,
    ) -> anyhow::Result<UpdateEnvironmentResult> {
        let _reservation = self.lifecycle.reserve(*database_identity).await;
        let Some(database) = self.control_db.get_database_by_identity(database_identity)? else {
            anyhow::bail!("Database not found: {}", database_identity.to_abbreviated_hex());
        };

        // standalone does not support replication.
        let num_replicas = 1;

        anyhow::ensure!(
            database.owner_identity == *publisher,
            "database ownership changed before publication"
        );
        let database_id = database.id;

        let leader = self.leader(database_id).await?;
        let update_result = leader
            .update_environment(database, environment, expected_module_hash)
            .await?;
        if update_result.was_successful() {
            self.scale_replicas(database_id, database_identity, num_replicas)
                .await?;
        }

        anyhow::Ok(update_result)
    }
}

impl StandaloneEnv {
    async fn scale_replicas(
        &self,
        database_id: u64,
        database_identity: &Identity,
        desired_replicas: usize,
    ) -> anyhow::Result<()> {
        let replicas = self.control_db.get_replicas_by_database(database_id)?;
        if desired_replicas == 0 {
            log::info!("Decommissioning all replicas of database {database_identity}");
            for instance in replicas {
                self.delete_replica(instance.id).await?;
            }
        } else if desired_replicas > replicas.len() {
            let n = desired_replicas - replicas.len();
            log::info!(
                "Scaling up database {} from {} to {} replicas",
                database_identity,
                replicas.len(),
                n
            );
            for _ in 0..n {
                self.insert_replica(Replica {
                    id: 0,
                    database_id,
                    node_id: 0,
                    leader: false,
                })
                .await?;
            }
        } else if desired_replicas < replicas.len() {
            let n = replicas.len() - desired_replicas;
            log::info!(
                "Scaling down database {} from {} to {} replicas",
                database_identity,
                replicas.len(),
                n
            );
            for instance in replicas.into_iter().filter(|instance| !instance.leader).take(n) {
                self.delete_replica(instance.id).await?;
            }
        } else {
            log::debug!("Desired replica count {desired_replicas} for database {database_identity} already satisfied");
        }
        Ok(())
    }
}

impl spacetimedb_client_api::Authorization for StandaloneEnv {
    async fn authorize_action(
        &self,
        subject: Identity,
        database: Identity,
        action: spacetimedb_client_api::Action,
    ) -> Result<(), spacetimedb_client_api::Unauthorized> {
        // Creating a database is always allowed.
        if let spacetimedb_client_api::Action::CreateDatabase { .. } = action {
            return Ok(());
        }

        // Otherwise, the database must already exist,
        // and the `subject` equal to `database.owner_identity`.
        let database = self
            .get_database_by_identity(&database)
            .await?
            .with_context(|| format!("database {database} not found"))
            .with_context(|| format!("Unable to authorize {subject} to perform {action:?})"))?;
        if subject == database.owner_identity {
            return Ok(());
        }

        Err(spacetimedb_client_api::Unauthorized::Unauthorized {
            subject,
            action,
            database: database.database_identity.into(),
            source: None,
        })
    }

    async fn authorize_sql(
        &self,
        subject: Identity,
        database: Identity,
    ) -> Result<AuthCtx, spacetimedb_client_api::Unauthorized> {
        let database = self
            .get_database_by_identity(&database)
            .await?
            .with_context(|| format!("database {database} not found"))
            .with_context(|| format!("Unable to authorize {subject} for SQL"))?;

        Ok(AuthCtx::new(database.owner_identity, subject))
    }
}

impl StandaloneEnv {
    async fn insert_replica(&self, replica: Replica) -> Result<(), anyhow::Error> {
        let mut new_replica = replica.clone();
        let id = self.control_db.insert_replica(replica)?;
        new_replica.id = id;

        self.on_insert_replica(&new_replica).await?;

        Ok(())
    }

    async fn delete_replica(&self, replica_id: u64) -> Result<(), anyhow::Error> {
        self.delete_replica_with_timeout(replica_id, Duration::from_secs(60))
            .await
    }

    async fn delete_replica_with_timeout(&self, replica_id: u64, timeout: Duration) -> anyhow::Result<()> {
        self.control_db.delete_replica(replica_id)?;
        // Once the nomination is gone, finish retirement even if the HTTP client disconnects.
        // Reset also stops a host, but its old replica is still authoritative until the swap commits.
        let controller = self.host_controller.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            let shutdown = tokio::time::timeout_at(deadline, controller.begin_host_retirement(replica_id))
                .await
                .with_context(|| format!("replica={replica_id} shutdown timed out waiting for transactions"))?;
            Self::finish_retirement(replica_id, controller.data_dir.replica(replica_id), shutdown, deadline).await
        })
        .await?
    }

    async fn finish_retirement(
        replica_id: u64,
        dir: ReplicaDir,
        mut shutdown: tokio::task::JoinHandle<()>,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<()> {
        // After the transaction barrier, a slow snapshot can outlive the caller's deadline.
        // Keep the original join handle so a failed shutdown never authorizes removal.
        match tokio::time::timeout_at(deadline, &mut shutdown).await {
            Ok(result) => result?,
            Err(elapsed) => {
                tokio::spawn(async move {
                    if let Err(err) = shutdown.await {
                        log::error!("replica={replica_id} shutdown failed: {err}");
                    } else if let Err(err) = Self::remove_retired_replica(replica_id, dir).await {
                        log::error!("{err:#}");
                    }
                });
                return Err(elapsed).with_context(|| format!("replica={replica_id} shutdown timed out"));
            }
        }
        Self::remove_retired_replica(replica_id, dir).await
    }

    async fn remove_retired_replica(replica_id: u64, dir: ReplicaDir) -> anyhow::Result<()> {
        match tokio::fs::remove_dir_all(&dir).await {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err).with_context(|| format!("removing retired replica {replica_id} at {dir:?}")),
        }
    }

    async fn on_insert_replica(&self, instance: &Replica) -> Result<(), anyhow::Error> {
        if instance.leader {
            self.leader(instance.database_id).await.with_context(|| {
                format!(
                    "failed to start leader for database {}, replica {}",
                    instance.database_id, instance.id
                )
            })?;
        }

        Ok(())
    }

    async fn on_delete_replica(&self, replica_id: u64) -> anyhow::Result<()> {
        self.host_controller
            .exit_module_host(replica_id, Duration::from_secs(30))
            .await?;

        Ok(())
    }
}

impl HasWebSocketOptions for StandaloneEnv {
    fn websocket_options(&self) -> WebSocketOptions {
        self.websocket_options
    }
}

pub async fn exec_subcommand(cmd: &str, args: &ArgMatches, db_cores: JobCores) -> Result<(), anyhow::Error> {
    match cmd {
        "start" => start::exec(args, db_cores).await,
        "extract-schema" => extract_schema::exec(args).await,
        unknown => Err(anyhow::anyhow!("Invalid subcommand: {unknown}")),
    }
}

pub fn get_subcommands() -> Vec<Command> {
    vec![start::cli(), extract_schema::cli()]
}

pub async fn start_server(data_dir: &ServerDataDir, cert_dir: Option<&std::path::Path>) -> anyhow::Result<()> {
    let mut args: Vec<&std::ffi::OsStr> = vec!["start".as_ref(), "--data-dir".as_ref(), data_dir.0.as_os_str()];
    if let Some(cert_dir) = &cert_dir {
        args.extend(["--jwt-key-dir".as_ref(), cert_dir.as_os_str()])
    }
    let args = start::cli().try_get_matches_from(args)?;
    start::exec(&args, JobCores::without_pinned_cores()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use spacetimedb::db::Storage;
    use spacetimedb::host::module_host::ModuleHost;
    use spacetimedb_datastore::execution_context::Workload;
    use spacetimedb_paths::{cli::*, FromPathUnchecked};
    use std::fs;
    use tempfile::TempDir;

    fn test_config(tempdir: &TempDir) -> Result<(StandaloneOptions, CertificateAuthority, Arc<ServerDataDir>)> {
        // Use one subdir for keys and another for the data dir.
        let keys = tempdir.path().join("keys");
        let root = tempdir.path().join("data");
        let data_dir = Arc::new(ServerDataDir::from_path_unchecked(root));

        fs::create_dir_all(&keys)?;
        data_dir.create()?;

        let pub_key = PubKeyPath(keys.join("public"));
        let priv_key = PrivKeyPath(keys.join("private"));
        let ca = CertificateAuthority {
            jwt_pub_key_path: pub_key,
            jwt_priv_key_path: priv_key,
        };

        // Create the keys.
        ca.get_or_create_keys()?;
        let config = StandaloneOptions {
            db_config: db::Config {
                storage: Storage::Memory,
                page_pool_max_size: None,
            },
            durability: DurabilityConfig::default(),
            file_store: FileStoreConfig::default(),
            websocket: WebSocketOptions::default(),
            module_http: ModuleHttpConfig::default(),
            wasm: WasmConfig::default(),
            v8: V8Config::default(),
        };

        Ok((config, ca, data_dir))
    }

    async fn live_replica(tempdir: &TempDir) -> Result<(Arc<StandaloneEnv>, ModuleHost, u64, ReplicaDir)> {
        live_replica_for(tempdir, Identity::ZERO).await
    }

    async fn live_replica_for(
        tempdir: &TempDir,
        identity: Identity,
    ) -> Result<(Arc<StandaloneEnv>, ModuleHost, u64, ReplicaDir)> {
        let (mut config, ca, data_dir) = test_config(tempdir)?;
        config.db_config.storage = Storage::Disk;
        let env = StandaloneEnv::init(config, &ca, data_dir.clone(), JobCores::without_pinned_cores()).await?;
        // The empty module never makes inter-database calls.
        env.configure_idc(0)?;
        let definition = spacetimedb_lib::RawModuleDef::V9(Default::default());
        let bytes = spacetimedb_lib::bsatn::to_vec(&definition)?;
        let program = format!(
            r#"import {{ register_hooks }} from "spacetime:sys@1.0";
            register_hooks({{
                __call_reducer__() {{}},
                __describe_module__() {{ return new Uint8Array({bytes:?}); }}
            }});"#
        );
        let database = Database {
            id: 0,
            database_identity: identity,
            owner_identity: Identity::ZERO,
            host_type: HostType::Js,
            initial_program: env.program_store.put(program.as_bytes()).await?,
            bootstrap_generation: 0,
        };
        let (database, replica) =
            env.control_db
                .upsert_database_with_environment(database, None, EnvironmentMap::default(), &[])?;
        let host = env
            .host_controller
            .get_or_launch_module_host_with_bootstrap(database, replica.id)
            .await?;
        if let Some(completion) = host.bootstrap_completion {
            completion.wait().await?;
        }
        let dir = data_dir.replica(replica.id);
        assert!(dir.commit_log().0.is_dir());
        Ok((env, host.module, replica.id, dir))
    }

    #[tokio::test]
    async fn startup_sweep_distinguishes_empty_and_unreadable_replicas() -> Result<()> {
        let temp = TempDir::new()?;
        let (mut config, ca, data_dir) = test_config(&temp)?;
        config.db_config.storage = Storage::Disk;
        let env = StandaloneEnv::init(config, &ca, data_dir.clone(), JobCores::without_pinned_cores()).await?;
        let orphan = env.program_store.put(b"unreferenced").await?;
        let wasm = b"\0asm\x01\0\0\0";
        let bootstrap = env.program_store.put(wasm).await?;
        let database = Database {
            id: 0,
            database_identity: Identity::ZERO,
            owner_identity: Identity::ZERO,
            host_type: HostType::Wasm,
            initial_program: bootstrap,
            bootstrap_generation: 0,
        };
        let (database, replica) =
            env.control_db
                .upsert_database_with_environment(database, None, EnvironmentMap::default(), &[])?;

        // Compiling an empty Wasm module populates the real cache before ABI validation rejects it.
        let program = Program::from_bytes(HostType::Wasm.into(), &wasm[..]);
        assert!(env
            .host_controller
            .check_module_validity_with_environment(database, program, Default::default(),)
            .await
            .is_err());
        let root = data_dir.wasmtime_cache().0;
        let modules = root.join("programs").join(bootstrap.to_string()).join("modules");
        let legacy = root.join("modules");
        fs::rename(&modules, &legacy)?;
        let mut artifacts = Vec::new();
        for compiler in fs::read_dir(&legacy)? {
            let compiler = compiler?;
            for file in fs::read_dir(compiler.path())? {
                let file = file?;
                if file.file_type()?.is_file() && file.path().extension().is_none() {
                    artifacts.push((compiler.file_name(), file.file_name(), fs::read(file.path())?));
                }
            }
        }
        assert!(!artifacts.is_empty());

        // A file in place of the log directory makes inspection fail even when run as root.
        let dir = data_dir.replica(replica.id);
        fs::create_dir_all(&dir)?;
        let log = dir.commit_log();
        fs::write(&log, b"unreadable as a commit log")?;
        env.clone().collect_startup_programs().await;
        assert!(env.program_store.get(&orphan).await?.is_some());
        assert!(legacy.is_dir());
        assert!(!modules.exists());

        fs::remove_file(&log)?;
        fs::create_dir(&log)?;
        env.clone().collect_startup_programs().await;
        assert!(env.program_store.get(&orphan).await?.is_none());
        assert_eq!(env.program_store.get(&bootstrap).await?.as_deref(), Some(&wasm[..]));
        for (compiler, name, bytes) in artifacts {
            assert!(!legacy.join(&compiler).join(&name).exists());
            assert_eq!(fs::read(modules.join(compiler).join(name))?, bytes);
        }
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_delete_preserves_the_unmatched_replica_program() -> Result<()> {
        let temp = TempDir::new()?;
        let (env, host, replica, _) = live_replica(&temp).await?;
        let program = host.relational_db().program()?.unwrap();
        let database = env.control_db.get_replica_by_id(replica)?.unwrap().database_id;
        host.exit().await;
        host.relational_db().shutdown().await;
        drop(host);

        // Simulate a crash after the database deletion was flushed but before
        // the retirement task removed its replica row.
        assert_eq!(env.control_db.delete_database(database)?, Some(database));
        drop(env);
        let (mut config, ca, data_dir) = test_config(&temp)?;
        config.db_config.storage = Storage::Disk;
        let restarted = StandaloneEnv::init(config, &ca, data_dir, JobCores::without_pinned_cores()).await?;
        restarted.clone().collect_startup_programs().await;
        assert!(restarted.control_db.get_replica_by_id(replica)?.is_some());
        assert_eq!(restarted.program_store.get(&program.hash).await?, Some(program.bytes));
        Ok(())
    }

    #[tokio::test]
    async fn named_republication_waits_for_retirement_and_keeps_new_host_metrics() -> Result<()> {
        use spacetimedb::worker_metrics::ClientRejectCause;
        use spacetimedb_client_api::{ControlStateWriteAccess, DatabaseDef};

        let temp = TempDir::new()?;
        let identity = Identity::from_byte_array([43; 32]);
        let (env, host, _, _) = live_replica_for(&temp, identity).await?;
        let delayed = env.rejection_recorder(identity);
        let name: DomainName = "retained-name".parse()?;
        env.create_dns_record(&Identity::ZERO, &name, &identity).await?;
        let db = host.relational_db();
        let program = db.program()?.unwrap();
        let tx = db.begin_tx(Workload::Internal);
        let deleting = env.clone();
        let delete = tokio::spawn(async move { deleting.delete_database(&Identity::ZERO, &identity).await });
        host.exited().await;
        assert!(env.control_db.get_database_by_identity(&identity)?.is_none());
        let retained = env.lookup_database_identity(name.as_str()).await?.unwrap();
        assert_eq!(retained, identity);
        let publish = env.publish_database(
            &Identity::ZERO,
            DatabaseDef {
                database_identity: retained,
                program_bytes: program.bytes.into_vec().into(),
                num_replicas: None,
                host_type: HostType::Js,
                parent: None,
                organization: None,
            },
            MigrationPolicy::Compatible,
            EnvironmentUpdate::default(),
        );
        tokio::pin!(publish);
        tokio::select! {
            biased;
            result = &mut publish => panic!("published during shutdown: {result:?}"),
            () = std::future::ready(()) => {}
        }
        assert!(env.lifecycle.has_waiter(identity));
        let _ = db.release_tx(tx);
        delete.await??;
        let cause = ClientRejectCause::AuthorizationFailed;
        let absent = env.rejection_recorder(identity);
        assert!(publish.await?.is_none());
        let rejections = &WORKER_METRICS.ws_client_rejections;
        env.rejection_recorder(identity)(cause);
        assert_eq!(rejections.with_label_values(&identity, cause.as_str()).get(), 1);
        delayed(cause);
        absent(cause);
        assert_eq!(rejections.with_label_values(&identity, cause.as_str()).get(), 1);
        assert_eq!(
            WORKER_METRICS
                .module_host_init_attempts
                .with_label_values(&identity)
                .get(),
            1
        );
        env.delete_database(&Identity::ZERO, &identity).await?;
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_delete_finishes_the_sweep_after_the_transaction_barrier() -> Result<()> {
        use spacetimedb_client_api::ControlStateWriteAccess;

        let temp = TempDir::new()?;
        let identity = Identity::from_byte_array([44; 32]);
        let (env, host, _, dir) = live_replica_for(&temp, identity).await?;
        let attempts = &WORKER_METRICS.module_host_init_attempts;
        assert_eq!(attempts.with_label_values(&identity).get(), 1);
        let db = host.relational_db();
        let tx = db.begin_tx(Workload::Internal);
        let deleting = env.clone();
        let request = tokio::spawn(async move { deleting.delete_database(&Identity::ZERO, &identity).await });
        host.exited().await;
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        assert!(env.lifecycle.try_reserve(identity).is_err());
        assert_eq!(attempts.with_label_values(&identity).get(), 1);
        assert!(dir.commit_log().0.is_dir());
        let _ = db.release_tx(tx);
        let _reservation = env.lifecycle.reserve(identity).await;
        assert!(!dir.0.try_exists()?);
        assert!(attempts.remove_label_values(&identity).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn late_authorization_rejection_cannot_recreate_deleted_counter() -> Result<()> {
        use spacetimedb::worker_metrics::ClientRejectCause;
        use spacetimedb_client_api::ControlStateWriteAccess;

        let temp = TempDir::new()?;
        let identity = Identity::from_byte_array([45; 32]);
        let (env, _host, _, _) = live_replica_for(&temp, identity).await?;
        let cause = ClientRejectCause::AuthorizationFailed;
        let rejections = &WORKER_METRICS.ws_client_rejections;
        env.rejection_recorder(identity)(cause);
        assert_eq!(rejections.with_label_values(&identity, cause.as_str()).get(), 1);
        let record = env.rejection_recorder(identity);
        let (finish, ready) = tokio::sync::oneshot::channel();
        let delayed = tokio::spawn(async move {
            ready.await.unwrap();
            record(cause);
        });
        env.delete_database(&Identity::ZERO, &identity).await?;
        finish.send(()).unwrap();
        delayed.await?;
        assert!(rejections.remove_label_values(&identity, cause.as_str()).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn delete_waits_for_open_transaction() -> Result<()> {
        use spacetimedb_client_api::ControlStateWriteAccess;

        let temp = TempDir::new()?;
        let (env, host, _id, dir) = live_replica(&temp).await?;
        let db = host.relational_db();
        let tx = db.begin_tx(Workload::Internal);
        let delete = tokio::spawn(async move { env.delete_database(&Identity::ZERO, &Identity::ZERO).await });
        host.exited().await;
        assert!(!delete.is_finished());
        assert!(dir.commit_log().0.is_dir());
        let _ = db.release_tx(tx);
        delete.await??;
        assert!(!dir.0.try_exists()?);
        Ok(())
    }

    #[tokio::test]
    async fn delete_timeout_preserves_files_after_shutdown() -> Result<()> {
        let temp = TempDir::new()?;
        let (env, host, id, dir) = live_replica(&temp).await?;
        let db = host.relational_db();
        let tx = db.begin_tx(Workload::Internal);
        // Test-only timeout exception to force expiration while the transaction holds the barrier.
        let error = env.delete_replica_with_timeout(id, Duration::ZERO).await.unwrap_err();
        assert!(error.is::<tokio::time::error::Elapsed>());
        assert!(dir.commit_log().0.is_dir());
        host.exited().await;
        let _ = db.release_tx(tx);
        // A second exit joins the detached shutdown without requesting file removal.
        env.host_controller
            .exit_module_host(id, Duration::from_secs(60))
            .await?;
        assert!(!env.host_controller.managed_replicas().contains(&id));
        assert!(dir.commit_log().0.is_dir());
        Ok(())
    }

    #[tokio::test]
    async fn delete_finishes_after_slow_snapshot_drain() -> Result<()> {
        use tokio::time::{timeout, Instant};

        let temp = TempDir::new()?;
        let (env, _host, id, dir) = live_replica(&temp).await?;
        env.control_db.delete_replica(id)?;
        let limit = Duration::from_secs(60);
        let shutdown = timeout(limit, env.host_controller.begin_host_retirement(id)).await?;
        // Model a snapshot that holds its lock past the deadline after the transaction barrier.
        let lock = dir.0.join("snapshot.lock");
        fs::write(&lock, b"pending")?;
        let (release, drain) = tokio::sync::oneshot::channel();
        let slow_shutdown = tokio::spawn(async move {
            shutdown.await.unwrap();
            drain.await.unwrap();
            fs::remove_file(lock).unwrap();
        });
        // Test-only timeout exception to expire the caller while the drain is blocked.
        let error = StandaloneEnv::finish_retirement(id, dir.clone(), slow_shutdown, Instant::now())
            .await
            .unwrap_err();
        assert!(error.is::<tokio::time::error::Elapsed>());
        assert!(dir.commit_log().0.is_dir());
        assert!(dir.0.join("snapshot.lock").is_file());
        release.send(()).unwrap();
        timeout(limit, async {
            while dir.0.try_exists().unwrap() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_reports_non_directory_before_removal() -> Result<()> {
        let temp = TempDir::new()?;
        let (env, host, id, dir) = live_replica(&temp).await?;
        // Fail before recursion starts, since a later error can leave a partial tree.
        let saved = temp.path().join("saved");
        fs::rename(&dir, &saved)?;
        fs::write(&dir, b"obstruction")?;
        let error = env.delete_replica(id).await.unwrap_err();
        host.exited().await;
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::NotADirectory
        );
        assert_eq!(fs::read(&dir)?, b"obstruction");
        assert!(saved.join("clog").is_dir());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_retires_metrics_even_if_directory_removal_fails() -> Result<()> {
        use spacetimedb_client_api::ControlStateWriteAccess;

        let temp = TempDir::new()?;
        let identity = Identity::from_byte_array([46; 32]);
        let (env, host, _, dir) = live_replica_for(&temp, identity).await?;
        let attempts = &WORKER_METRICS.module_host_init_attempts;
        assert_eq!(attempts.with_label_values(&identity).get(), 1);
        fs::rename(&dir, temp.path().join("saved"))?;
        fs::write(&dir, b"obstruction")?;
        let error = env.delete_database(&Identity::ZERO, &identity).await.unwrap_err();
        host.exited().await;
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::NotADirectory
        );
        assert_eq!(fs::read(&dir)?, b"obstruction");
        assert!(attempts.remove_label_values(&identity).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn exit_and_delete_retire_all_published_database_series() -> Result<()> {
        use spacetimedb::host::FunctionArgs;
        use spacetimedb_client_api::{ControlStateWriteAccess, DatabaseDef};
        use spacetimedb_lib::{db::raw_def::v9::RawModuleDefV9Builder, AlgebraicType, RawModuleDef};

        let temp = TempDir::new()?;
        let (config, ca, data_dir) = test_config(&temp)?;
        let env = StandaloneEnv::init(config, &ca, data_dir, JobCores::without_pinned_cores()).await?;
        env.configure_idc(0)?;
        let mut builder = RawModuleDefV9Builder::new();
        builder
            .build_table_with_new_type("items", [("id", AlgebraicType::U64)], true)
            .finish();
        for name in ["first", "second"] {
            builder.add_reducer(name, spacetimedb_lib::ProductType::unit(), None);
        }
        let bytes = spacetimedb_lib::bsatn::to_vec(&RawModuleDef::V9(builder.finish()))?;
        let program = format!(
            r#"import {{ register_hooks }} from "spacetime:sys@1.0";
            register_hooks({{
                __call_reducer__() {{ return {{ tag: "ok", value: {{}} }}; }},
                __describe_module__() {{ return new Uint8Array({bytes:?}); }}
            }});"#
        );

        enum Retirement {
            Exit,
            Delete,
            ResetThenDelete,
        }
        use Retirement::*;
        for (id, retirement) in [(48, Delete), (47, Exit), (49, ResetThenDelete)] {
            let identity = Identity::from_byte_array([id; 32]);
            env.publish_database(
                &Identity::ZERO,
                DatabaseDef {
                    database_identity: identity,
                    program_bytes: program.clone().into_bytes().into(),
                    num_replicas: None,
                    host_type: HostType::Js,
                    parent: None,
                    organization: None,
                },
                MigrationPolicy::Compatible,
                EnvironmentUpdate::default(),
            )
            .await?;
            let database = env.control_db.get_database_by_identity(&identity)?.unwrap();
            let leader = env.leader(database.id).await?;
            let module = leader.module().await?;
            for name in ["first", "second"] {
                let result = module
                    .call_reducer(Identity::ZERO, None, None, None, None, name, FunctionArgs::Nullary)
                    .await?;
                Result::from(result)?;
            }
            let key = identity.to_string();
            let series = || {
                env.gather_metrics()
                    .into_iter()
                    .filter_map(|family| {
                        family
                            .get_metric()
                            .iter()
                            .any(|metric| metric.get_label().iter().any(|label| label.value() == key))
                            .then(|| family.name().to_owned())
                    })
                    .collect::<Vec<_>>()
            };
            module.relational_db().update_data_size_metrics();
            let live = series();
            assert!(live
                .iter()
                .any(|name| name == "spacetime_reducer_plus_query_duration_sec"));
            assert!(live.iter().any(|name| name == "spacetime_data_size_table_num_rows"));

            match retirement {
                Exit => {
                    env.host_controller
                        .exit_module_host(leader.replica_id, Duration::MAX)
                        .await?
                }
                Delete => env.delete_database(&Identity::ZERO, &identity).await?,
                ResetThenDelete => {
                    let pause = env.reset_after_shutdown.get_or_init(|| tokio::sync::Barrier::new(2));
                    let reset = env.reset_database(
                        &Identity::ZERO,
                        DatabaseResetDef {
                            database_identity: identity,
                            program_bytes: None,
                            num_replicas: None,
                            host_type: None,
                        },
                        EnvironmentMap::default(),
                    );
                    let lookup = async {
                        pause.wait().await;
                        let result = env.leader(database.id).await;
                        pause.wait().await;
                        Ok(result)
                    };
                    let ((), lookup) = tokio::try_join!(reset, lookup)?;
                    assert!(matches!(lookup, Err(GetLeaderHostError::LaunchError { .. })));
                    assert_ne!(env.leader(database.id).await?.replica_id, leader.replica_id);
                    env.delete_database(&Identity::ZERO, &identity).await?;
                }
            }
            assert_eq!(series(), Vec::<String>::new());
            // A late instance prefetches zero-valued reducer handles.
            for name in ["first", "second"] {
                let _ = WORKER_METRICS
                    .reducer_plus_query_duration
                    .with_label_values(&identity, name);
                let _ = DB_METRICS.reducer_wasmtime_fuel_used.with_label_values(&identity, name);
            }
            // A blocking reporter can outlive the task that submitted it.
            module.relational_db().update_data_size_metrics();
            assert_eq!(series(), Vec::<String>::new());
        }
        Ok(())
    }

    #[tokio::test]
    async fn delete_retires_only_the_deleted_databases_metric_series() -> Result<()> {
        use prometheus::core::Collector;
        use spacetimedb_client_api::ControlStateWriteAccess;

        let tempdir = TempDir::new()?;
        let second = TempDir::new()?;
        let deleted = Identity::from_byte_array([41; 32]);
        let other = Identity::from_byte_array([42; 32]);
        let (env, _, _, _) = live_replica_for(&tempdir, deleted).await?;
        let (other_env, _, _, _) = live_replica_for(&second, other).await?;

        let durations = &WORKER_METRICS.reducer_plus_query_duration;
        let counters = &DB_METRICS.reducer_wasmtime_fuel_used;
        let queues = &WORKER_METRICS.instance_queue_length;
        for db in [&deleted, &other] {
            for reducer in ["first", "second"] {
                durations.with_label_values(db, reducer).observe(0.5);
                counters.with_label_values(db, reducer).inc();
            }
            queues.with_label_values(db).set(3);
        }
        let count = |collector: &dyn Collector, db: Identity| {
            collector
                .collect()
                .iter()
                .flat_map(|family| family.get_metric())
                .filter(|metric| metric.get_label().iter().any(|pair| pair.value() == db.to_string()))
                .count()
        };
        assert_eq!(count(durations, deleted), 2);
        env.delete_database(&Identity::ZERO, &deleted).await?;
        for collector in [durations as &dyn Collector, counters, queues] {
            assert_eq!(count(collector, deleted), 0);
        }
        assert_eq!(count(durations, other), 2);
        assert_eq!(count(counters, other), 2);
        assert_eq!(queues.with_label_values(&other).get(), 3);
        other_env.delete_database(&Identity::ZERO, &other).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_removes_only_the_retired_replica() -> Result<()> {
        use spacetimedb_client_api::ControlStateWriteAccess;

        let tempdir = TempDir::new()?;
        let (mut config, ca, data_dir) = test_config(&tempdir)?;
        config.db_config.storage = Storage::Disk;
        let env = StandaloneEnv::init(config, &ca, data_dir.clone(), JobCores::without_pinned_cores()).await?;
        let database = Database {
            id: 0,
            database_identity: Identity::ZERO,
            owner_identity: Identity::ZERO,
            host_type: HostType::Wasm,
            initial_program: spacetimedb_lib::hash_bytes(b"module"),
            bootstrap_generation: 0,
        };
        let (database, replica) =
            env.control_db
                .upsert_database_with_environment(database, None, EnvironmentMap::default(), &[])?;
        let dir = data_dir.replica(replica.id);
        let sibling = data_dir.replica(replica.id + 1);
        fs::create_dir_all(dir.commit_log())?;
        fs::write(dir.commit_log().0.join("segment"), b"data")?;
        fs::create_dir_all(&sibling)?;

        // A reset can still fail after stopping the host.
        env.on_delete_replica(replica.id).await?;
        assert!(dir.0.is_dir());
        env.delete_database(&database.owner_identity, &database.database_identity)
            .await?;
        assert!(!dir.0.try_exists()?);
        assert!(sibling.0.is_dir());
        assert!(env.control_db.get_replica_by_id(replica.id)?.is_none());

        // A lookup that read the old nomination must not recreate the directory.
        assert!(env
            .host_controller
            .get_or_launch_module_host(database, replica.id)
            .await
            .is_err());
        assert!(!dir.0.try_exists()?);
        env.delete_replica(replica.id).await?;
        Ok(())
    }

    #[tokio::test]
    async fn ensure_init_grabs_lock() -> Result<()> {
        let tempdir = TempDir::new()?;
        let (config, ca, data_dir) = test_config(&tempdir)?;
        let _env = StandaloneEnv::init(config.clone(), &ca, data_dir.clone(), JobCores::without_pinned_cores()).await?;
        // Ensure that we have a lock.
        assert!(
            StandaloneEnv::init(config, &ca, data_dir.clone(), JobCores::without_pinned_cores())
                .await
                .is_err()
        );

        Ok(())
    }
}
