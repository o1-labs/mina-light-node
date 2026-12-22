use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

/// How the node verifies blocks, under `mina_light_node_`: how long a proof takes to check,
/// how long after its timestamp a block is verified, and the queue of blocks waiting.
#[derive(Clone, Debug)]
pub struct VerifyMetrics {
    verify_seconds: Histogram,
    block_delay_seconds: Histogram,
    queue_blocks: Gauge,
    queue_dropped: Counter,
}

impl VerifyMetrics {
    pub fn register(&self, registry: &mut Registry) {
        let registry = registry.sub_registry_with_prefix("mina_light_node");
        registry.register(
            "verify_seconds",
            "how long checking a block's proof took",
            self.verify_seconds.clone(),
        );
        registry.register(
            "block_delay_seconds",
            "how long after its timestamp a block was verified",
            self.block_delay_seconds.clone(),
        );
        registry.register(
            "verify_queue_blocks",
            "blocks waiting to be verified",
            self.queue_blocks.clone(),
        );
        registry.register(
            "verify_queue_dropped",
            "blocks dropped because the verify queue was full",
            self.queue_dropped.clone(),
        );
    }

    /// A block is going onto the verify queue.
    pub fn queued(&self) {
        self.queue_blocks.inc();
    }

    /// The queue was full, so the block that was going onto it was dropped.
    pub fn dropped(&self) {
        self.queue_blocks.dec();
        self.queue_dropped.inc();
    }

    /// A block was taken off the queue to be verified.
    pub fn dequeued(&self) {
        self.queue_blocks.dec();
    }

    /// Checking a block's proof took `took`.
    pub fn checked(&self, took: Duration) {
        self.verify_seconds.observe(took.as_secs_f64());
    }

    /// A block stamped `timestamp_ms` (milliseconds since 1970) was verified at `now`. A
    /// block stamped in the future, by a clock ahead of this one, counts as no delay.
    pub fn verified(&self, timestamp_ms: u64, now: SystemTime) {
        let now_ms = now
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        let delay_ms = now_ms.saturating_sub(timestamp_ms);
        self.block_delay_seconds.observe(delay_ms as f64 / 1000.0);
    }
}

impl Default for VerifyMetrics {
    fn default() -> Self {
        Self {
            // On devnet a proof took 2 to 10 seconds to check; the buckets reach a minute
            // for a starved CPU.
            verify_seconds: Histogram::new(
                [0.5, 1.0, 2.0, 3.0, 5.0, 7.5, 10.0, 20.0, 30.0, 60.0].into_iter(),
            ),
            // A slot is 180 s: a block verified more than a slot late is stale.
            block_delay_seconds: Histogram::new(
                [1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 180.0, 360.0].into_iter(),
            ),
            queue_blocks: Gauge::default(),
            queue_dropped: Counter::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metric::render;
    use crate::metric::tests::sample;

    fn rendered(metrics: &VerifyMetrics) -> String {
        let mut registry = Registry::default();
        metrics.register(&mut registry);
        render(&[&registry])
    }

    #[test]
    fn follows_the_queue() {
        let metrics = VerifyMetrics::default();
        metrics.queued();
        metrics.queued();
        metrics.queued();
        metrics.dropped();
        metrics.dequeued();
        let text = rendered(&metrics);
        assert_eq!(
            sample(&text, "mina_light_node_verify_queue_blocks"),
            Some(1.0)
        );
        assert_eq!(
            sample(&text, "mina_light_node_verify_queue_dropped_total"),
            Some(1.0)
        );
    }

    #[test]
    fn times_proof_checks() {
        let metrics = VerifyMetrics::default();
        metrics.checked(Duration::from_millis(800));
        let text = rendered(&metrics);
        assert_eq!(
            sample(&text, "mina_light_node_verify_seconds_count"),
            Some(1.0)
        );
        assert_eq!(
            sample(&text, "mina_light_node_verify_seconds_sum"),
            Some(0.8)
        );
    }

    #[test]
    fn measures_the_delay_from_the_blocks_timestamp() {
        let metrics = VerifyMetrics::default();
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        metrics.verified(992_500, now);
        let text = rendered(&metrics);
        assert_eq!(
            sample(&text, "mina_light_node_block_delay_seconds_sum"),
            Some(7.5)
        );
    }

    #[test]
    fn a_block_from_the_future_has_no_delay() {
        let metrics = VerifyMetrics::default();
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        metrics.verified(1_003_000, now);
        let text = rendered(&metrics);
        assert_eq!(
            sample(&text, "mina_light_node_block_delay_seconds_sum"),
            Some(0.0)
        );
        assert_eq!(
            sample(&text, "mina_light_node_block_delay_seconds_count"),
            Some(1.0)
        );
    }
}
