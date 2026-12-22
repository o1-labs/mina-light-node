use std::borrow::Cow;

use prometheus_client::collector::Collector;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::registry::{Descriptor, LocalMetric};
use prometheus_client::MaybeOwned;
use tikv_jemalloc_ctl::{epoch, stats};

/// jemalloc's statistics, read at scrape time: how much the node allocated and how much of
/// it jemalloc keeps from the OS. Meaningful where jemalloc is the global allocator, as in
/// `mina-light-node-server`. Shows nothing if jemalloc cannot be read.
#[derive(Debug, Default)]
pub struct JemallocCollector;

impl JemallocCollector {
    fn samples() -> tikv_jemalloc_ctl::Result<[(&'static str, &'static str, usize); 5]> {
        // The statistics are a snapshot taken at the last epoch: take a new one.
        epoch::advance()?;
        Ok([
            (
                "jemalloc_allocated_bytes",
                "bytes allocated by the application",
                stats::allocated::read()?,
            ),
            (
                "jemalloc_active_bytes",
                "bytes in active pages allocated by the application",
                stats::active::read()?,
            ),
            (
                "jemalloc_resident_bytes",
                "bytes in physically resident data pages mapped by the allocator",
                stats::resident::read()?,
            ),
            (
                "jemalloc_retained_bytes",
                "bytes in virtual memory mappings retained rather than returned to the OS",
                stats::retained::read()?,
            ),
            (
                "jemalloc_metadata_bytes",
                "bytes dedicated to the allocator's metadata",
                stats::metadata::read()?,
            ),
        ])
    }
}

impl Collector for JemallocCollector {
    fn collect<'a>(
        &'a self,
    ) -> Box<dyn Iterator<Item = (Cow<'a, Descriptor>, MaybeOwned<'a, Box<dyn LocalMetric>>)> + 'a>
    {
        let samples = Self::samples().map(Vec::from).unwrap_or_default();
        Box::new(samples.into_iter().map(|(name, help, bytes)| {
            let descriptor = Descriptor::new(name, help, None, None, vec![]);
            let gauge: Box<dyn LocalMetric> =
                Box::new(ConstGauge::new(i64::try_from(bytes).unwrap_or(i64::MAX)));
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

    #[test]
    fn shows_the_allocators_statistics() {
        let mut registry = Registry::default();
        registry.register_collector(Box::new(JemallocCollector));
        let text = render(&[&registry]);
        for name in [
            "jemalloc_allocated_bytes",
            "jemalloc_active_bytes",
            "jemalloc_resident_bytes",
            "jemalloc_retained_bytes",
            "jemalloc_metadata_bytes",
        ] {
            assert!(sample(&text, name) > Some(0.0), "{name} in {text}");
        }
    }
}
