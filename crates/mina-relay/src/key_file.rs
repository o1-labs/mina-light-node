//! A node's libp2p key, kept in a file so its peer ID survives restarts. A block producer
//! behind a relay names the relay by peer ID, so the relay has to keep the same one.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::path::Path;

use libp2p::identity::Keypair;

use crate::KeyFileError;

/// The key in `path`, or a new ed25519 key written there if the file does not exist yet.
pub fn load_or_create(path: &Path) -> Result<Keypair, KeyFileError> {
    match std::fs::read(path) {
        Ok(bytes) => {
            Keypair::from_protobuf_encoding(&bytes).map_err(|source| KeyFileError::Decode {
                path: path.to_owned(),
                source,
            })
        }
        Err(e) if e.kind() == ErrorKind::NotFound => create(path),
        Err(source) => Err(KeyFileError::Io {
            path: path.to_owned(),
            source,
        }),
    }
}

/// Write a new ed25519 key, the type Mina nodes use, to `path`, readable by its owner only.
fn create(path: &Path) -> Result<Keypair, KeyFileError> {
    let key = Keypair::generate_ed25519();
    let bytes = key
        .to_protobuf_encoding()
        .expect("an ed25519 key always encodes");
    let io = |source| KeyFileError::Io {
        path: path.to_owned(),
        source,
    };
    let mut file = owner_only().open(path).map_err(io)?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(io)?;
    Ok(key)
}

/// Create the file, never overwrite one, and keep it private to its owner.
fn owner_only() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// A fresh path in a directory of its own, removed with the guard.
    struct TempPath(PathBuf);

    impl TempPath {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("key-file-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir.join("p2p.key"))
        }
    }

    impl Drop for TempPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
        }
    }

    #[test]
    fn keeps_the_same_peer_id_across_restarts() {
        let path = TempPath::new("restart");
        let first = load_or_create(&path.0).unwrap();
        let second = load_or_create(&path.0).unwrap();
        assert_eq!(
            first.public().to_peer_id(),
            second.public().to_peer_id(),
            "the second start reads the key the first one wrote"
        );
    }

    #[cfg(unix)]
    #[test]
    fn writes_the_key_readable_by_its_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = TempPath::new("mode");
        load_or_create(&path.0).unwrap();
        let mode = std::fs::metadata(&path.0).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn refuses_a_file_that_is_not_a_key() {
        let path = TempPath::new("garbage");
        std::fs::write(&path.0, b"not a key").unwrap();
        assert!(matches!(
            load_or_create(&path.0),
            Err(KeyFileError::Decode { .. })
        ));
        assert_eq!(
            std::fs::read(&path.0).unwrap(),
            b"not a key",
            "a bad key file is left for the operator, never replaced"
        );
    }

    #[test]
    fn reports_a_missing_directory() {
        let path = TempPath::new("nodir");
        let missing = path.0.parent().unwrap().join("no/such/dir/p2p.key");
        assert!(matches!(
            load_or_create(&missing),
            Err(KeyFileError::Io { .. })
        ));
    }
}
