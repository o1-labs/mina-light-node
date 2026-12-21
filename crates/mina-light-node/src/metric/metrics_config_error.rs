use std::net::AddrParseError;

/// The metrics variable has a value the node cannot use.
#[derive(Debug, thiserror::Error)]
pub enum MetricsConfigError {
    /// Not an `ip:port` address.
    #[error("{var}: {value}: {source}")]
    Addr {
        var: &'static str,
        value: String,
        source: AddrParseError,
    },
}
