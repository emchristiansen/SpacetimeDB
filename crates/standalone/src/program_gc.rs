use crate::{ControlDb, DiskStorage, Hash, HostController};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use tokio::sync::RwLock;

pub(super) enum Collection {
    Startup,
    Retirement,
}

pub(super) struct ProgramGc {
    storage: crate::db::Storage,
    // Different database identities can publish the same hash. Only collection
    // needs exclusive access, so unrelated publishes still run concurrently.
    pub gate: std::sync::Arc<RwLock<()>>,
    // Replica IDs are never reused. Invalidate before updating, including if
    // the caller goes away while the host is still committing the migration.
    committed: Mutex<HashMap<u64, Hash>>,
}

impl ProgramGc {
    pub fn new(storage: crate::db::Storage) -> Self {
        Self {
            storage,
            gate: Default::default(),
            committed: Default::default(),
        }
    }

    pub fn updating(&self, replica: u64) {
        self.committed.lock().unwrap().remove(&replica);
    }

    pub async fn collect(
        &self,
        reason: Collection,
        control: &ControlDb,
        hosts: &HostController,
        storage: &DiskStorage,
    ) -> anyhow::Result<()> {
        // The control database and program store persist even when replica
        // reads use EmptyHistory. Only disk mode can establish the live set.
        if matches!(self.storage, crate::db::Storage::Memory) {
            log::warn!("skipping program collection: in-memory storage cannot inspect disk replicas");
            return Ok(());
        }
        let exclusive = self.gate.clone().write_owned().await;
        let cache = hosts.data_dir.wasmtime_cache().0;
        // Unknown entries may remain indefinitely. Only startup needs to
        // migrate the old shared cache or replay already inspected replicas.
        let legacy = matches!(reason, Collection::Startup) && cache.join("modules").try_exists()?;
        let mut live = HashSet::new();
        let mut programs = HashMap::new();
        let mut committed = HashMap::new();
        let databases: HashMap<_, _> = control.get_databases()?.into_iter().map(|db| (db.id, db)).collect();
        live.extend(databases.values().map(|db| db.initial_program));
        // Deleting the database and retiring its replicas are separate durable
        // operations. A crash between them leaves no binding for a cold read.
        for replica in control.get_replicas()? {
            let Some(db) = databases.get(&replica.database_id) else {
                log::warn!(
                    "skipping program collection: replica {} has no database {}",
                    replica.id,
                    replica.database_id
                );
                return Ok(());
            };
            let cached = self.committed.lock().unwrap().get(&replica.id).copied();
            let hash = if let Some(hash) = cached {
                hash
            } else if let Some(program) = hosts.committed_program(db, replica.id).await? {
                if legacy {
                    programs.insert(program.hash, program.bytes);
                }
                program.hash
            } else {
                // Successful inspection found no additional reference.
                // Keep the bootstrap hash above and inspect this replica again next time.
                continue;
            };
            live.insert(hash);
            committed.insert(replica.id, hash);
        }
        *self.committed.lock().unwrap() = committed;
        let storage = storage.clone();
        spacetimedb::host::program_inspection::blocking(move || {
            let _exclusive = exclusive;
            storage.retain_programs(&live, &cache, legacy.then_some(programs))
        })
        .await?
    }
}
