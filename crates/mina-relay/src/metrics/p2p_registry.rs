use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use prometheus_client::registry::Registry;

/// The p2p layer's metrics, shared between the gossip task, which replaces them with every
/// swarm it builds, and whoever renders `/metrics`. Empty until the first swarm is built.
#[derive(Clone, Debug, Default)]
pub struct P2pRegistry(Arc<RwLock<Registry>>);

impl P2pRegistry {
    /// The metrics of the swarm running now.
    pub fn read(&self) -> RwLockReadGuard<'_, Registry> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Show `registry`, the metrics of a new swarm, in place of the last one's.
    pub(crate) fn replace(&self, registry: Registry) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = registry;
    }
}
