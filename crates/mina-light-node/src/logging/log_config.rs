use super::{LogConfigError, LogFormat, LOG_FORMAT_VAR};
use crate::trust::config::{process_env, var};

/// How the node logs: in [`LOG_FORMAT_VAR`]'s format, `text` unless it is set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogConfig {
    pub format: LogFormat,
}

impl LogConfig {
    pub fn from_env() -> Result<Self, LogConfigError> {
        Self::from_lookup(process_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, LogConfigError> {
        let Some(value) = var(&lookup, LOG_FORMAT_VAR) else {
            return Ok(Self::default());
        };
        let format = LogFormat::named(&value).ok_or(LogConfigError::Format {
            var: LOG_FORMAT_VAR,
            value,
        })?;
        Ok(Self { format })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(value: Option<&str>) -> Result<LogConfig, LogConfigError> {
        LogConfig::from_lookup(|name| {
            assert_eq!(name, LOG_FORMAT_VAR);
            value.map(str::to_string)
        })
    }

    #[test]
    fn text_unless_set() {
        assert_eq!(config(None).unwrap().format, LogFormat::Text);
        assert_eq!(config(Some("  ")).unwrap().format, LogFormat::Text);
    }

    #[test]
    fn reads_the_format() {
        assert_eq!(config(Some("json")).unwrap().format, LogFormat::Json);
        assert_eq!(config(Some(" text ")).unwrap().format, LogFormat::Text);
    }

    #[test]
    fn names_the_variable_when_the_format_is_unknown() {
        let error = config(Some("yaml")).unwrap_err().to_string();
        assert_eq!(error, "LIGHT_NODE_LOG_FORMAT: yaml: expected text or json");
    }
}
