use crate::{ControlDb, DiskStorage, Hash, HostController};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use tokio::sync::RwLock;

#[derive(Default)]
pub(super) struct ProgramGc {
    // Different database identities can publish the same hash. Only collection
    // needs exclusive access, so unrelated publishes still run concurrently.
    pub gate: std::sync::Arc<RwLock<()>>,
    // Replica IDs are never reused. Invalidate before updating, including if
    // the caller goes away while the host is still committing the migration.
    committed: Mutex<HashMap<u64, Hash>>,
}

impl ProgramGc {
    pub fn updating(&self, replica: u64) {
        self.committed.lock().unwrap().remove(&replica);
    }

    pub async fn collect(
        &self,
        control: &ControlDb,
        hosts: &HostController,
        storage: &DiskStorage,
    ) -> anyhow::Result<()> {
        let exclusive = self.gate.clone().write_owned().await;
        let cache = hosts.data_dir.wasmtime_cache().0;
        let legacy = cache.join("modules").try_exists()?;
        let mut live = HashSet::new();
        let mut programs = HashMap::new();
        let mut committed = HashMap::new();
        for db in control.get_databases()? {
            // The bootstrap binding can outlive an update to st_module.
            live.insert(db.initial_program);
            for replica in control.get_replicas_by_database(db.id)? {
                let cached = self.committed.lock().unwrap().get(&replica.id).copied();
                let hash = if let Some(hash) = cached.filter(|_| !legacy) {
                    hash
                } else if let Some(program) = hosts.committed_program(&db, replica.id).await? {
                    if legacy {
                        programs.insert(program.hash, program.bytes);
                    }
                    program.hash
                } else {
                    db.initial_program
                };
                live.insert(hash);
                committed.insert(replica.id, hash);
            }
        }
        *self.committed.lock().unwrap() = committed;
        let storage = storage.clone();
        tokio::task::spawn_blocking(move || {
            let _exclusive = exclusive;
            storage.retain_programs(&live, &cache, legacy.then_some(programs))
        })
        .await?
    }
}
