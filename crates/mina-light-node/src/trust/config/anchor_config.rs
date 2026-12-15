use std::path::PathBuf;

use super::{process_env, var, ConfigError, ANCHOR_FILE_VAR, CHECKPOINT_VAR};
use crate::trust::BlockId;

/// Where the anchor comes from: [`CHECKPOINT_VAR`] and [`ANCHOR_FILE_VAR`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AnchorConfig {
    /// A block the operator trusts.
    pub checkpoint: Option<BlockId>,
    /// Where the anchor is saved when it moves.
    pub anchor_file: Option<PathBuf>,
}

impl AnchorConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(process_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let checkpoint = var(&lookup, CHECKPOINT_VAR)
            .map(|value| value.parse())
            .transpose()
            .map_err(|source| ConfigError::Block {
                var: CHECKPOINT_VAR,
                source,
            })?;
        Ok(Self {
            checkpoint,
            anchor_file: var(&lookup, ANCHOR_FILE_VAR).map(PathBuf::from),
        })
    }

    /// The anchor saved in [`AnchorConfig::anchor_file`], if there is one.
    pub fn saved_anchor(&self) -> Result<Option<BlockId>, ConfigError> {
        let Some(path) = &self.anchor_file else {
            return Ok(None);
        };
        BlockId::load(path).map_err(|source| ConfigError::Block {
            var: ANCHOR_FILE_VAR,
            source,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "3NLuKQmhHVKQ6s2LSjdEVHqb4uAbeUQuHxKt9v3XVnEqhUnEZdUL";

    fn config(vars: &[(&str, &str)]) -> Result<AnchorConfig, ConfigError> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        AnchorConfig::from_lookup(move |name| {
            vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
        })
    }

    #[test]
    fn unset_and_blank_mean_none() {
        assert_eq!(config(&[]).unwrap(), AnchorConfig::default());
        assert_eq!(
            config(&[(CHECKPOINT_VAR, "  "), (ANCHOR_FILE_VAR, "")]).unwrap(),
            AnchorConfig::default()
        );
    }

    #[test]
    fn reads_the_checkpoint_and_the_file() {
        let read = config(&[
            (CHECKPOINT_VAR, &format!(" 604310:{HASH} ")),
            (ANCHOR_FILE_VAR, "/var/lib/anchor"),
        ])
        .unwrap();
        assert_eq!(read.checkpoint.unwrap().height, 604310);
        assert_eq!(read.anchor_file, Some(PathBuf::from("/var/lib/anchor")));
    }

    #[test]
    fn a_bad_checkpoint_names_the_variable() {
        let error = config(&[(CHECKPOINT_VAR, "604310")]).unwrap_err();
        assert!(error.to_string().starts_with(CHECKPOINT_VAR), "{error}");
    }
}
