use std::path::PathBuf;

/// The libp2p key file could not be read, decoded or written.
#[derive(Debug, thiserror::Error)]
pub enum KeyFileError {
    /// Reading or writing the file failed.
    #[error("{}: {source}", path.display())]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The file holds something other than a libp2p key.
    #[error("{}: not a libp2p key: {source}", path.display())]
    Decode {
        path: PathBuf,
        source: libp2p::identity::DecodingError,
    },
}
