//! Prometheus metrics of the p2p layer: libp2p's own (connections, Kademlia, gossipsub per
//! topic) and the bytes the node's streams carry. They are kept in a registry of their own,
//! made anew with every swarm the node builds and published to the [`P2pRegistry`] given in
//! [`RelayOptions`](crate::RelayOptions), where `/metrics` reads them.

mod bandwidth_collector;
mod p2p_registry;
mod swarm_metrics;
#[cfg(test)]
mod tests;

pub(crate) use bandwidth_collector::BandwidthCollector;
pub use p2p_registry::P2pRegistry;
pub(crate) use swarm_metrics::SwarmMetrics;
