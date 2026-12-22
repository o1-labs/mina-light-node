use std::borrow::Cow;

use procfs::process::{LimitValue, Process};
use prometheus_client::collector::Collector;
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::registry::{Descriptor, LocalMetric};
use prometheus_client::MaybeOwned;

/// The process's CPU time, memory, threads and open files, read from `/proc` at scrape
/// time, under the standard `process_*` names. Shows nothing if `/proc` cannot be read.
#[derive(Debug, Default)]
pub struct ProcessCollector;

/// One sample, before it becomes a descriptor and a constant metric.
enum Sample {
    Counter(&'static str, &'static str, f64),
    Gauge(&'static str, &'static str, f64),
}

impl ProcessCollector {
    fn samples() -> procfs::ProcResult<Vec<Sample>> {
        let process = Process::myself()?;
        let stat = process.stat()?;
        let ticks = procfs::ticks_per_second() as f64;
        let mut samples = vec![
            Sample::Counter(
                "process_cpu_seconds",
                "user and system CPU time spent in seconds",
                (stat.utime + stat.stime) as f64 / ticks,
            ),
            Sample::Gauge(
                "process_resident_memory_bytes",
                "resident memory size in bytes",
                (stat.rss * procfs::page_size()) as f64,
            ),
            Sample::Gauge(
                "process_virtual_memory_bytes",
                "virtual memory size in bytes",
                stat.vsize as f64,
            ),
            Sample::Gauge(
                "process_threads",
                "number of OS threads",
                stat.num_threads as f64,
            ),
            Sample::Gauge(
                "process_start_time_seconds",
                "start time of the process since the Unix epoch in seconds",
                procfs::boot_time_secs()? as f64 + stat.starttime as f64 / ticks,
            ),
            Sample::Gauge(
                "process_open_fds",
                "number of open file descriptors",
                process.fd_count()? as f64,
            ),
        ];
        if let LimitValue::Value(max) = process.limits()?.max_open_files.soft_limit {
            samples.push(Sample::Gauge(
                "process_max_fds",
                "maximum number of open file descriptors",
                max as f64,
            ));
        }
        Ok(samples)
    }
}

impl Collector for ProcessCollector {
    fn collect<'a>(
        &'a self,
    ) -> Box<dyn Iterator<Item = (Cow<'a, Descriptor>, MaybeOwned<'a, Box<dyn LocalMetric>>)> + 'a>
    {
        let samples = Self::samples().unwrap_or_default();
        Box::new(samples.into_iter().map(|sample| {
            let (name, help, metric): (_, _, Box<dyn LocalMetric>) = match sample {
                Sample::Counter(name, help, value) => {
                    (name, help, Box::new(ConstCounter::new(value)))
                }
                Sample::Gauge(name, help, value) => (name, help, Box::new(ConstGauge::new(value))),
            };
            let descriptor = Descriptor::new(name, help, None, None, vec![]);
            (Cow::Owned(descriptor), MaybeOwned::Owned(metric))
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
    fn shows_this_process() {
        let mut registry = Registry::default();
        registry.register_collector(Box::new(ProcessCollector));
        let text = render(&[&registry]);
        assert!(
            sample(&text, "process_resident_memory_bytes") > Some(0.0),
            "{text}"
        );
        assert!(
            sample(&text, "process_cpu_seconds_total") >= Some(0.0),
            "{text}"
        );
        assert!(sample(&text, "process_threads") >= Some(1.0), "{text}");
        assert!(sample(&text, "process_open_fds") >= Some(3.0), "{text}");
        let started = sample(&text, "process_start_time_seconds").unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        assert!(now - started >= 0.0 && now - started < 3600.0, "{text}");
    }
}
