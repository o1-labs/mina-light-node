use mina_relay::P2pRegistry;
use prometheus_client::registry::Registry;

use super::render;

/// What `/metrics` renders: the node's registry, and the p2p layer's, which the gossip task
/// replaces with every swarm it builds.
#[derive(Debug)]
pub struct MetricsEndpoint {
    node: Registry,
    p2p: P2pRegistry,
}

impl MetricsEndpoint {
    pub fn new(node: Registry, p2p: P2pRegistry) -> Self {
        Self { node, p2p }
    }

    /// Both registries, in the OpenMetrics text format.
    pub fn render(&self) -> String {
        render(&[&self.node, &self.p2p.read()])
    }
}
