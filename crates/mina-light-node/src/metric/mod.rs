//! Prometheus metrics. The library's models describe what they expose as [`Metric`]s; the
//! server reads them at scrape time through a [`SnapshotCollector`] registered in a
//! `prometheus_client` registry, with collectors for the process, the allocator and the
//! tokio runtime, and [`VerifyMetrics`] the verifier records as it goes, and renders it
//! with the p2p layer's registry through a [`MetricsEndpoint`].

mod exposition;
#[cfg(not(target_env = "msvc"))]
mod jemalloc_collector;
mod metric_kind;
mod metrics_config;
mod metrics_config_error;
mod metrics_endpoint;
#[cfg(target_os = "linux")]
mod process_collector;
mod runtime_collector;
mod snapshot_collector;
mod verify_metrics;

pub use exposition::{render, CONTENT_TYPE};
#[cfg(not(target_env = "msvc"))]
pub use jemalloc_collector::JemallocCollector;
pub use metric_kind::MetricKind;
pub use metrics_config::MetricsConfig;
pub use metrics_config_error::MetricsConfigError;
pub use metrics_endpoint::MetricsEndpoint;
#[cfg(target_os = "linux")]
pub use process_collector::ProcessCollector;
pub use runtime_collector::RuntimeCollector;
pub use snapshot_collector::SnapshotCollector;
pub use verify_metrics::VerifyMetrics;

/// An `ip:port` to serve `/metrics` on, alone, instead of on the HTTP API's address: keeps
/// the metrics off a public API port.
pub const METRICS_ADDR_VAR: &str = "LIGHT_NODE_METRICS_ADDR";

/// One sample: a counter or gauge with its help text, read when `/metrics` is scraped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metric {
    /// The sample's name as Prometheus stores it. A counter's ends in `_total`.
    pub name: &'static str,
    pub kind: MetricKind,
    pub help: &'static str,
    pub value: u64,
}

impl Metric {
    /// A counter. Its name ends in `_total`, the suffix OpenMetrics gives counter samples.
    pub fn counter(name: &'static str, help: &'static str, value: u64) -> Self {
        debug_assert!(
            name.ends_with("_total"),
            "counter {name} must end in _total"
        );
        Self {
            name,
            kind: MetricKind::Counter,
            help,
            value,
        }
    }

    pub fn gauge(name: &'static str, help: &'static str, value: u64) -> Self {
        Self {
            name,
            kind: MetricKind::Gauge,
            help,
            value,
        }
    }

    /// The name of the metric family: a counter's name without `_total`, which the
    /// OpenMetrics encoder adds back to the sample, so the stored name stays `name`.
    pub fn family_name(&self) -> &'static str {
        match self.kind {
            MetricKind::Counter => self.name.strip_suffix("_total").unwrap_or(self.name),
            MetricKind::Gauge => self.name,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The sum of a metric's samples in OpenMetrics text, over all its labels.
    pub(crate) fn sample(text: &str, name: &str) -> Option<f64> {
        let values: Vec<f64> = text
            .lines()
            .filter(|line| {
                line.strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with(' ') || rest.starts_with('{'))
            })
            .filter_map(|line| line.rsplit(' ').next()?.parse().ok())
            .collect();
        (!values.is_empty()).then(|| values.iter().sum())
    }

    #[test]
    fn a_counter_family_drops_the_total_suffix() {
        let metric = Metric::counter("mina_light_node_verified_total", "verified blocks", 3);
        assert_eq!(metric.family_name(), "mina_light_node_verified");
    }

    #[test]
    fn a_gauge_family_keeps_its_name() {
        let metric = Metric::gauge("mina_light_node_peers", "connected peers", 23);
        assert_eq!(metric.family_name(), "mina_light_node_peers");
    }

    #[test]
    #[should_panic(expected = "must end in _total")]
    fn a_counter_without_the_total_suffix_is_refused() {
        Metric::counter("mina_light_node_verified", "verified blocks", 3);
    }
}
