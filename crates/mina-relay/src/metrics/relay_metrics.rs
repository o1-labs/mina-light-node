use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

use super::{MessageKind, RpcMetrics};

/// What the relay does for its private peers, under `mina_relay_`: whether they are
/// connected, what they publish through it, and the RPC streams it forwards for them. No
/// metric is labelled with a private peer's ID.
#[derive(Clone, Debug, Default)]
pub(crate) struct RelayMetrics {
    pub(crate) private_peers: Gauge,
    pub(crate) private_peers_connected: Gauge,
    pub(crate) private_peer_disconnects: Counter,
    pub(crate) private_peer_messages: Family<MessageKind, Counter>,
    pub(crate) rpc: RpcMetrics,
}

impl RelayMetrics {
    pub(crate) fn register(registry: &mut Registry) -> Self {
        let registry = registry.sub_registry_with_prefix("mina_relay");
        let metrics = Self {
            rpc: RpcMetrics::register(registry),
            ..Self::default()
        };
        registry.register(
            "private_peers",
            "private peers the node relays for",
            metrics.private_peers.clone(),
        );
        registry.register(
            "private_peers_connected",
            "private peers connected now",
            metrics.private_peers_connected.clone(),
        );
        registry.register(
            "private_peer_disconnects",
            "times a private peer lost its last connection",
            metrics.private_peer_disconnects.clone(),
        );
        registry.register(
            "private_peer_messages",
            "gossip messages private peers published through the node, by kind",
            metrics.private_peer_messages.clone(),
        );
        metrics
    }
}
