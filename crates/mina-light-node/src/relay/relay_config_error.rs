use mina_relay::{KeyFileError, PrivatePeerError};

/// An environment variable the relay reads has a value it cannot use.
#[derive(Debug, thiserror::Error)]
pub enum RelayConfigError {
    /// An entry is not a peer ID or a multiaddress with one.
    #[error("{var}: {source}")]
    PrivatePeer {
        var: &'static str,
        source: PrivatePeerError,
    },
    /// The key file could not be read or created.
    #[error("{var}: {source}")]
    Key {
        var: &'static str,
        source: KeyFileError,
    },
}
