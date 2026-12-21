use std::time::Duration;

use super::{process_env, var, ConfigError, CROSS_CHECK_SECS_VAR, CROSS_CHECK_URLS_VAR};

/// Which nodes to compare the chain with, and how often: [`CROSS_CHECK_URLS_VAR`] and
/// [`CROSS_CHECK_SECS_VAR`].
#[derive(Clone, Debug, PartialEq)]
pub struct CrossCheckConfig {
    /// GraphQL endpoints of other Mina nodes.
    pub sources: Vec<String>,
    pub every: Duration,
}

impl CrossCheckConfig {
    /// How often to cross-check when [`CROSS_CHECK_SECS_VAR`] is not set.
    pub const DEFAULT_EVERY: Duration = Duration::from_secs(300);

    /// The configuration, or `None` when no source is set: cross-checking is off.
    pub fn from_env() -> Result<Option<Self>, ConfigError> {
        Self::from_lookup(process_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, ConfigError> {
        let sources: Vec<String> = var(&lookup, CROSS_CHECK_URLS_VAR)
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(String::from)
            .collect();
        if sources.is_empty() {
            return Ok(None);
        }
        let every = match var(&lookup, CROSS_CHECK_SECS_VAR) {
            None => Self::DEFAULT_EVERY,
            Some(value) => {
                value
                    .parse()
                    .map(Duration::from_secs)
                    .map_err(|_| ConfigError::Seconds {
                        var: CROSS_CHECK_SECS_VAR,
                        value,
                    })?
            }
        };
        Ok(Some(Self { sources, every }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(
        vars: &[(&'static str, &'static str)],
    ) -> Result<Option<CrossCheckConfig>, ConfigError> {
        let vars = vars.to_vec();
        CrossCheckConfig::from_lookup(move |name| {
            vars.iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_string())
        })
    }

    #[test]
    fn no_source_means_off() {
        assert_eq!(config(&[]).unwrap(), None);
        assert_eq!(config(&[(CROSS_CHECK_URLS_VAR, " , ")]).unwrap(), None);
    }

    #[test]
    fn reads_the_sources_and_the_interval() {
        let read = config(&[
            (
                CROSS_CHECK_URLS_VAR,
                "https://a/graphql, https://b/graphql,",
            ),
            (CROSS_CHECK_SECS_VAR, "60"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(read.sources, ["https://a/graphql", "https://b/graphql"]);
        assert_eq!(read.every, Duration::from_secs(60));

        let default = config(&[(CROSS_CHECK_URLS_VAR, "https://a/graphql")])
            .unwrap()
            .unwrap();
        assert_eq!(default.every, CrossCheckConfig::DEFAULT_EVERY);
    }

    #[test]
    fn a_bad_interval_names_the_variable() {
        let error = config(&[
            (CROSS_CHECK_URLS_VAR, "https://a/graphql"),
            (CROSS_CHECK_SECS_VAR, "5m"),
        ])
        .unwrap_err();
        assert!(
            error.to_string().starts_with(CROSS_CHECK_SECS_VAR),
            "{error}"
        );
    }
}
