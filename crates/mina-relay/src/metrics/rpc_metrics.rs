use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{exponential_buckets, Histogram};
use prometheus_client::registry::Registry;

use super::{StreamDirection, StreamOutcome, UpstreamAttempt};

/// The RPC streams the relay forwards for its private peers, under `mina_relay_rpc_`.
#[derive(Clone, Debug)]
pub(crate) struct RpcMetrics {
    pub(crate) streams: Family<StreamOutcome, Counter>,
    pub(crate) upstream_attempts: Family<UpstreamAttempt, Counter>,
    pub(crate) full_nodes: Gauge,
    pub(crate) open_streams: Gauge,
    pub(crate) bytes: Family<StreamDirection, Counter>,
    pub(crate) stream_seconds: Histogram,
}

impl RpcMetrics {
    pub(crate) fn register(registry: &mut Registry) -> Self {
        let metrics = Self::default();
        let registry = registry.sub_registry_with_prefix("rpc");
        registry.register(
            "streams",
            "RPC streams private peers opened, by what became of them",
            metrics.streams.clone(),
        );
        registry.register(
            "upstream_attempts",
            "full nodes asked to take a forwarded RPC stream, by their answer",
            metrics.upstream_attempts.clone(),
        );
        registry.register(
            "full_nodes",
            "connected full nodes RPC streams can be forwarded to",
            metrics.full_nodes.clone(),
        );
        registry.register(
            "open_streams",
            "forwarded RPC streams open now",
            metrics.open_streams.clone(),
        );
        registry.register(
            "bytes",
            "bytes carried by forwarded RPC streams, by direction",
            metrics.bytes.clone(),
        );
        registry.register(
            "stream_seconds",
            "how long forwarded RPC streams stayed open",
            metrics.stream_seconds.clone(),
        );
        metrics
    }
}

impl Default for RpcMetrics {
    /// Metrics no registry shows, for a swarm without one and for tests.
    fn default() -> Self {
        Self {
            streams: Family::default(),
            upstream_attempts: Family::default(),
            full_nodes: Gauge::default(),
            open_streams: Gauge::default(),
            bytes: Family::default(),
            // 5 ms to about 22 min: a single call, a stream of sync-ledger answers, and
            // past the 15-minute limit, so streams that reach it show as such.
            stream_seconds: Histogram::new(exponential_buckets(0.005, 4.0, 10)),
        }
    }
}
