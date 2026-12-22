use std::borrow::Cow;
use std::fmt;

use prometheus_client::collector::Collector;
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::registry::{Descriptor, LocalMetric};
use prometheus_client::MaybeOwned;

use super::{Metric, MetricKind};

/// Reads [`Metric`]s at scrape time: values kept elsewhere (atomics, the verified tip, the
/// anchoring status) are not copied into the registry, the closure reads them when
/// `/metrics` is rendered. A metric the closure leaves out is not shown.
pub struct SnapshotCollector {
    snapshot: Box<dyn Fn() -> Vec<Metric> + Send + Sync>,
}

impl SnapshotCollector {
    pub fn new(snapshot: impl Fn() -> Vec<Metric> + Send + Sync + 'static) -> Self {
        Self {
            snapshot: Box::new(snapshot),
        }
    }
}

impl fmt::Debug for SnapshotCollector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotCollector").finish_non_exhaustive()
    }
}

impl Collector for SnapshotCollector {
    fn collect<'a>(
        &'a self,
    ) -> Box<dyn Iterator<Item = (Cow<'a, Descriptor>, MaybeOwned<'a, Box<dyn LocalMetric>>)> + 'a>
    {
        Box::new((self.snapshot)().into_iter().map(|metric| {
            let descriptor = Descriptor::new(metric.family_name(), metric.help, None, None, vec![]);
            let sample: Box<dyn LocalMetric> = match metric.kind {
                MetricKind::Counter => Box::new(ConstCounter::new(metric.value)),
                MetricKind::Gauge => Box::new(ConstGauge::new(gauge_value(metric.value))),
            };
            (Cow::Owned(descriptor), MaybeOwned::Owned(sample))
        }))
    }
}

/// OpenMetrics gauges are signed; every gauge this node shows is far below `i64::MAX`.
fn gauge_value(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use prometheus_client::registry::Registry;

    use super::*;
    use crate::metric::render;

    fn rendered(snapshot: impl Fn() -> Vec<Metric> + Send + Sync + 'static) -> String {
        let mut registry = Registry::default();
        registry.register_collector(Box::new(SnapshotCollector::new(snapshot)));
        render(&[&registry])
    }

    #[test]
    fn keeps_the_sample_names_of_counters_and_gauges() {
        let out = rendered(|| {
            vec![
                Metric::counter("mina_light_node_verified_total", "verified blocks", 3),
                Metric::gauge("mina_light_node_peers", "connected peers", 23),
            ]
        });
        assert_eq!(
            out,
            "# HELP mina_light_node_verified verified blocks.\n\
             # TYPE mina_light_node_verified counter\n\
             mina_light_node_verified_total 3\n\
             # HELP mina_light_node_peers connected peers.\n\
             # TYPE mina_light_node_peers gauge\n\
             mina_light_node_peers 23\n\
             # EOF\n"
        );
    }

    #[test]
    fn reads_the_values_at_every_render() {
        let mut registry = Registry::default();
        let count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1));
        let read = count.clone();
        registry.register_collector(Box::new(SnapshotCollector::new(move || {
            vec![Metric::counter(
                "mina_light_node_reorgs_total",
                "reorgs adopted",
                read.load(std::sync::atomic::Ordering::Relaxed),
            )]
        })));
        assert!(render(&[&registry]).contains("mina_light_node_reorgs_total 1\n"));
        count.store(5, std::sync::atomic::Ordering::Relaxed);
        assert!(render(&[&registry]).contains("mina_light_node_reorgs_total 5\n"));
    }

    #[test]
    fn leaves_out_what_the_snapshot_leaves_out() {
        let out = rendered(Vec::new);
        assert_eq!(out, "# EOF\n");
    }
}
