use std::net::SocketAddr;

use super::{MetricsConfigError, METRICS_ADDR_VAR};
use crate::trust::config::{process_env, var};

/// Where `/metrics` is served: on its own address when [`METRICS_ADDR_VAR`] is set, else
/// on the HTTP API's address, as before.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetricsConfig {
    /// The address `/metrics` alone is served on, away from the API.
    pub addr: Option<SocketAddr>,
}

impl MetricsConfig {
    pub fn from_env() -> Result<Self, MetricsConfigError> {
        Self::from_lookup(process_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, MetricsConfigError> {
        let addr = var(&lookup, METRICS_ADDR_VAR)
            .map(|value| {
                value.parse().map_err(|source| MetricsConfigError::Addr {
                    var: METRICS_ADDR_VAR,
                    value,
                    source,
                })
            })
            .transpose()?;
        Ok(Self { addr })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(value: Option<&str>) -> Result<MetricsConfig, MetricsConfigError> {
        MetricsConfig::from_lookup(|name| {
            assert_eq!(name, METRICS_ADDR_VAR);
            value.map(str::to_string)
        })
    }

    #[test]
    fn unset_keeps_metrics_on_the_api_address() {
        assert_eq!(config(None).unwrap(), MetricsConfig { addr: None });
        assert_eq!(config(Some("  ")).unwrap(), MetricsConfig { addr: None });
    }

    #[test]
    fn reads_the_metrics_address() {
        let config = config(Some(" 127.0.0.1:9645 ")).unwrap();
        assert_eq!(config.addr, Some("127.0.0.1:9645".parse().unwrap()));
    }

    #[test]
    fn names_the_variable_when_the_address_is_wrong() {
        let error = config(Some("localhost")).unwrap_err();
        assert!(error
            .to_string()
            .starts_with("LIGHT_NODE_METRICS_ADDR: localhost:"));
    }
}
