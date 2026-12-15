//! Prometheus samples the library's models expose, for the server's `/metrics`.

mod metric_kind;

use std::fmt;

pub use metric_kind::MetricKind;

/// One sample in the Prometheus text format, with its help and type lines.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metric {
    pub name: &'static str,
    pub kind: MetricKind,
    pub help: &'static str,
    pub value: u64,
}

impl Metric {
    pub fn counter(name: &'static str, help: &'static str, value: u64) -> Self {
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
}

impl fmt::Display for Metric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            name,
            kind,
            help,
            value,
        } = self;
        writeln!(
            f,
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prints_in_the_prometheus_text_format() {
        let metric = Metric::gauge("mina_light_node_anchor_height", "height of the anchor", 7);
        assert_eq!(
            metric.to_string(),
            "# HELP mina_light_node_anchor_height height of the anchor\n\
             # TYPE mina_light_node_anchor_height gauge\n\
             mina_light_node_anchor_height 7\n"
        );
    }
}
