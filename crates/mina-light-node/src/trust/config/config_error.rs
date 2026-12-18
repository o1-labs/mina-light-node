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
}
