//! Prometheus metrics of the p2p layer: libp2p's own (connections, Kademlia, gossipsub per
//! topic), the bytes the node's streams carry, and what the relay does for its private
//! peers. They are kept in a registry of their own,
//! made anew with every swarm the node builds and published to the [`P2pRegistry`] given in
//! [`RelayOptions`](crate::RelayOptions), where `/metrics` reads them.

mod bandwidth_collector;
mod message_kind;
mod p2p_registry;
mod relay_metrics;
mod rpc_metrics;
mod stream_direction;
mod stream_outcome;
mod swarm_metrics;
#[cfg(test)]
mod tests;
mod upstream_attempt;

pub(crate) use bandwidth_collector::BandwidthCollector;
pub(crate) use message_kind::MessageKind;
pub use p2p_registry::P2pRegistry;
pub(crate) use relay_metrics::RelayMetrics;
pub(crate) use rpc_metrics::RpcMetrics;
pub(crate) use stream_direction::StreamDirection;
pub(crate) use stream_outcome::StreamOutcome;
pub(crate) use swarm_metrics::SwarmMetrics;
pub(crate) use upstream_attempt::UpstreamAttempt;
