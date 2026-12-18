use std::path::PathBuf;

use super::{process_env, var, ConfigError, ANCHOR_FILE_VAR, CHECKPOINT_VAR};
use crate::trust::BlockId;

/// Where the anchor comes from: [`CHECKPOINT_VAR`] and [`ANCHOR_FILE_VAR`]. Setting either
/// turns anchoring on.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AnchorConfig {
    /// A block the operator trusts.
    pub checkpoint: Option<BlockId>,
    /// Where the anchor is saved when it moves.
    pub anchor_file: Option<PathBuf>,
}

impl AnchorConfig {
    /// The anchoring settings, or `None` when neither variable is set: anchoring is off.
    pub fn from_env() -> Result<Option<Self>, ConfigError> {
        Self::from_lookup(process_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, ConfigError> {
        let checkpoint = var(&lookup, CHECKPOINT_VAR)
            .map(|value| value.parse())
            .transpose()
            .map_err(|source| ConfigError::Block {
                var: CHECKPOINT_VAR,
                source,
            })?;
        let config = Self {
            checkpoint,
            anchor_file: var(&lookup, ANCHOR_FILE_VAR).map(PathBuf::from),
        };
        Ok((config != Self::default()).then_some(config))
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

    fn config(vars: &[(&str, &str)]) -> Result<Option<AnchorConfig>, ConfigError> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        AnchorConfig::from_lookup(move |name| {
            vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
        })
    }

    #[test]
    fn anchoring_is_off_when_both_are_unset_or_blank() {
        assert_eq!(config(&[]).unwrap(), None);
        assert_eq!(
            config(&[(CHECKPOINT_VAR, "  "), (ANCHOR_FILE_VAR, "")]).unwrap(),
            None
        );
    }

    #[test]
    fn reads_the_checkpoint_and_the_file() {
        let read = config(&[
            (CHECKPOINT_VAR, &format!(" 604310:{HASH} ")),
            (ANCHOR_FILE_VAR, "/var/lib/anchor"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(read.checkpoint.unwrap().height, 604310);
        assert_eq!(read.anchor_file, Some(PathBuf::from("/var/lib/anchor")));
    }

    #[test]
    fn the_file_alone_turns_anchoring_on() {
        let read = config(&[(ANCHOR_FILE_VAR, "/var/lib/anchor")])
            .unwrap()
            .unwrap();
        assert_eq!(read.checkpoint, None);
        assert_eq!(read.anchor_file, Some(PathBuf::from("/var/lib/anchor")));
    }

    #[test]
    fn a_bad_checkpoint_names_the_variable() {
        let error = config(&[(CHECKPOINT_VAR, "604310")]).unwrap_err();
        assert!(error.to_string().starts_with(CHECKPOINT_VAR), "{error}");
    }
}
