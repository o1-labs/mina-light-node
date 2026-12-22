use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;

/// The content type of [`render`]'s output: the OpenMetrics text format.
pub const CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// Every metric in `registry`, in the OpenMetrics text format.
pub fn render(registry: &Registry) -> String {
    let mut out = String::new();
    encode(&mut out, registry).expect("writing to a String does not fail");
    out
}
