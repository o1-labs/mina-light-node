use std::borrow::Cow;

use prometheus_client::collector::Collector;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::registry::{Descriptor, LocalMetric};
use prometheus_client::MaybeOwned;
use tokio::runtime::Handle;

/// The tokio runtime's workers, live tasks and the depth of its shared queue, read at
/// scrape time: a queue that keeps growing means tasks wait for a worker.
#[derive(Debug)]
pub struct RuntimeCollector(Handle);

impl RuntimeCollector {
    pub fn new(runtime: Handle) -> Self {
        Self(runtime)
    }
}

impl Collector for RuntimeCollector {
    fn collect<'a>(
        &'a self,
    ) -> Box<dyn Iterator<Item = (Cow<'a, Descriptor>, MaybeOwned<'a, Box<dyn LocalMetric>>)> + 'a>
    {
        let metrics = self.0.metrics();
        let samples = [
            (
                "tokio_workers",
                "worker threads of the runtime",
                metrics.num_workers(),
            ),
            (
                "tokio_alive_tasks",
                "tasks spawned and not yet finished",
                metrics.num_alive_tasks(),
            ),
            (
                "tokio_global_queue_depth",
                "tasks waiting in the runtime's shared queue",
                metrics.global_queue_depth(),
            ),
        ];
        Box::new(samples.into_iter().map(|(name, help, value)| {
            let descriptor = Descriptor::new(name, help, None, None, vec![]);
            let gauge: Box<dyn LocalMetric> =
                Box::new(ConstGauge::new(i64::try_from(value).unwrap_or(i64::MAX)));
            (Cow::Owned(descriptor), MaybeOwned::Owned(gauge))
        }))
    }
}

#[cfg(test)]
mod tests {
    use prometheus_client::registry::Registry;

    use super::*;
    use crate::metric::render;
    use crate::metric::tests::sample;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shows_the_runtime() {
        let mut registry = Registry::default();
        registry.register_collector(Box::new(RuntimeCollector::new(Handle::current())));
        let task = tokio::spawn(std::future::pending::<()>());
        let text = render(&[&registry]);
        task.abort();
        assert_eq!(sample(&text, "tokio_workers"), Some(2.0), "{text}");
        assert!(sample(&text, "tokio_alive_tasks") >= Some(1.0), "{text}");
        assert!(
            sample(&text, "tokio_global_queue_depth").is_some(),
            "{text}"
        );
    }
}
