use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;

/// The content type of [`render`]'s output: the OpenMetrics text format.
pub const CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// The OpenMetrics end-of-exposition line, which ends every rendered registry.
const EOF_LINE: &str = "# EOF\n";

/// Every metric in `registries`, in the OpenMetrics text format, as one exposition. No two
/// registries may hold a metric of the same name.
pub fn render(registries: &[&Registry]) -> String {
    let mut out = String::new();
    for registry in registries {
        encode(&mut out, registry).expect("writing to a String does not fail");
        out.truncate(out.len() - EOF_LINE.len());
    }
    out.push_str(EOF_LINE);
    out
}

#[cfg(test)]
mod tests {
    use prometheus_client::metrics::counter::Counter;
    use prometheus_client::metrics::gauge::Gauge;

    use super::*;

    #[test]
    fn renders_several_registries_as_one_exposition() {
        let mut node = Registry::default();
        let verified = Counter::<u64>::default();
        verified.inc();
        node.register("verified", "verified blocks", verified);
        let mut p2p = Registry::default();
        let peers = Gauge::<i64>::default();
        peers.set(4);
        p2p.register("peers", "connected peers", peers);
        assert_eq!(
            render(&[&node, &p2p]),
            "# HELP verified verified blocks.\n\
             # TYPE verified counter\n\
             verified_total 1\n\
             # HELP peers connected peers.\n\
             # TYPE peers gauge\n\
             peers 4\n\
             # EOF\n"
        );
    }

    #[test]
    fn renders_no_registry_as_an_empty_exposition() {
        assert_eq!(render(&[]), "# EOF\n");
    }
}
