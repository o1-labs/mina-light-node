use libp2p::metrics::Metrics;
use prometheus_client::registry::Registry;

/// The metrics of one swarm: libp2p's, recorded from the swarm's events, in a registry of
/// their own that gossipsub and the bandwidth collector also register in.
pub(crate) struct SwarmMetrics {
    pub(crate) registry: Registry,
    pub(crate) libp2p: Metrics,
}

impl SwarmMetrics {
    pub(crate) fn new() -> Self {
        let mut registry = Registry::default();
        let libp2p = Metrics::new(&mut registry);
        Self { registry, libp2p }
    }

    /// Where gossipsub registers its metrics: per topic, under `libp2p_gossipsub_`.
    pub(crate) fn gossipsub_registry(&mut self) -> &mut Registry {
        self.registry.sub_registry_with_prefix("libp2p_gossipsub")
    }
}
