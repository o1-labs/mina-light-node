use super::{ANCHOR_FILE_VAR, CHECKPOINT_VAR, CROSS_CHECK_URLS_VAR};
use crate::trust::BlockIdError;

/// An environment variable the trust checks read has a value they cannot use.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// It should name a block, or a file holding one.
    #[error("{var}: {source}")]
    Block {
        var: &'static str,
        source: BlockIdError,
    },
    /// It should be a whole number of seconds.
    #[error("{var}: {value:?} is not a number of seconds")]
    Seconds { var: &'static str, value: String },
    /// Cross-checking compares a block of the anchored chain, so it needs anchoring on.
    #[error("{CROSS_CHECK_URLS_VAR} needs anchoring: set {CHECKPOINT_VAR} or {ANCHOR_FILE_VAR}")]
    CrossCheckWithoutAnchoring,
}
