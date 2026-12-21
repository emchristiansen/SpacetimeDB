use spacetimedb::identity::Identity;
use spacetimedb::messages::control_db::Replica;
use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{futures::OwnedNotified, Notify};

/// A name can outlive the database and resolve to the same identity on republication.
/// Only in-flight operations occupy entries, including during detached shutdown.
#[derive(Default)]
pub(super) struct DatabaseLifecycle {
    active: Mutex<HashMap<Identity, Arc<Notify>>>,
    resetting: Mutex<HashSet<u64>>,
}

pub(super) struct ResetGuard<'a> {
    lifecycle: &'a DatabaseLifecycle,
    replicas: &'a [Replica],
}

impl Drop for ResetGuard<'_> {
    fn drop(&mut self) {
        let mut resetting = self.lifecycle.resetting.lock().unwrap();
        for replica in self.replicas {
            resetting.remove(&replica.id);
        }
    }
}

pub(super) struct Reservation {
    lifecycle: Arc<DatabaseLifecycle>,
    identity: Identity,
}

impl DatabaseLifecycle {
    pub(super) fn is_resetting(&self, replica_id: u64) -> bool {
        self.resetting.lock().unwrap().contains(&replica_id)
    }

    pub(super) fn block_launches<'a>(&'a self, replicas: &'a [Replica]) -> ResetGuard<'a> {
        let mut resetting = self.resetting.lock().unwrap();
        resetting.extend(replicas.iter().map(|replica| replica.id));
        ResetGuard {
            lifecycle: self,
            replicas,
        }
    }

    #[cfg(test)]
    pub(super) fn has_waiter(&self, identity: Identity) -> bool {
        // Each pending OwnedNotified holds a reference in addition to the map's.
        self.active
            .lock()
            .unwrap()
            .get(&identity)
            .is_some_and(|notify| Arc::strong_count(notify) > 1)
    }

    pub(super) fn try_reserve(self: &Arc<Self>, identity: Identity) -> Result<Reservation, OwnedNotified> {
        match self.active.lock().unwrap().entry(identity) {
            // Subscribe before unlocking so a release before the first poll also wakes us.
            Entry::Occupied(entry) => Err(entry.get().clone().notified_owned()),
            Entry::Vacant(entry) => {
                entry.insert(Arc::default());
                Ok(Reservation {
                    lifecycle: self.clone(),
                    identity,
                })
            }
        }
    }

    pub(super) async fn reserve(self: &Arc<Self>, identity: Identity) -> Reservation {
        loop {
            match self.try_reserve(identity) {
                Ok(reservation) => return reservation,
                Err(released) => released.await,
            }
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let released = self.lifecycle.active.lock().unwrap().remove(&self.identity).unwrap();
        released.notify_waiters();
    }
}
