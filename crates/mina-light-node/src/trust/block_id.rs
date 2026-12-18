use std::fmt;
use std::path::Path;
use std::str::FromStr;

use mina_p2p_messages::v2::StateHash;
use serde::Serialize;

/// A block named by its height and state hash, written `height:state_hash`.
///
/// A trusted checkpoint is one of these, and so is the moving anchor the node saves.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BlockId {
    pub height: u32,
    #[serde(serialize_with = "serialize_state_hash")]
    pub state_hash: StateHash,
}

fn serialize_state_hash<S: serde::Serializer>(hash: &StateHash, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(hash)
}

/// A `height:state_hash` value that does not name a block.
#[derive(Debug, thiserror::Error)]
pub enum BlockIdError {
    #[error("expected height:state_hash, got {0:?}")]
    Format(String),
    #[error("{0:?} is not a block height")]
    Height(String),
    #[error("{0:?} is not a state hash")]
    StateHash(String),
    #[error("{path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
}

impl FromStr for BlockId {
    type Err = BlockIdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (height, hash) = s
            .trim()
            .split_once(':')
            .ok_or_else(|| BlockIdError::Format(s.to_string()))?;
        Ok(BlockId {
            height: height
                .trim()
                .parse()
                .map_err(|_| BlockIdError::Height(height.to_string()))?,
            state_hash: hash
                .trim()
                .parse()
                .map_err(|_| BlockIdError::StateHash(hash.to_string()))?,
        })
    }
}

impl fmt::Display for BlockId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.height, self.state_hash)
    }
}

impl BlockId {
    /// Read a block id saved with [`BlockId::save`]. `Ok(None)` when the file does not exist.
    pub fn load(path: &Path) -> Result<Option<Self>, BlockIdError> {
        match std::fs::read_to_string(path) {
            Ok(text) => text.parse().map(Some),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(BlockIdError::Io {
                path: path.display().to_string(),
                source,
            }),
        }
    }

    /// Write the block id to `path`, replacing the file in one step so a crash mid-write
    /// never leaves a truncated one.
    pub fn save(&self, path: &Path) -> Result<(), BlockIdError> {
        let io = |source| BlockIdError::Io {
            path: path.display().to_string(),
            source,
        };
        let partial = path.with_extension("partial");
        std::fs::write(&partial, format!("{self}\n")).map_err(io)?;
        std::fs::rename(&partial, path).map_err(io)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "3NLuKQmhHVKQ6s2LSjdEVHqb4uAbeUQuHxKt9v3XVnEqhUnEZdUL";

    #[test]
    fn parses_and_prints_height_colon_hash() {
        let id: BlockId = format!(" 604310 : {HASH}\n").parse().unwrap();
        assert_eq!(id.height, 604310);
        assert_eq!(id.to_string(), format!("604310:{HASH}"));
    }

    #[test]
    fn rejects_what_is_not_a_block() {
        assert!(matches!(
            "604310".parse::<BlockId>(),
            Err(BlockIdError::Format(_))
        ));
        assert!(matches!(
            format!("tip:{HASH}").parse::<BlockId>(),
            Err(BlockIdError::Height(_))
        ));
        assert!(matches!(
            "604310:3Nnope".parse::<BlockId>(),
            Err(BlockIdError::StateHash(_))
        ));
    }

    #[test]
    fn saves_and_loads() {
        let dir = std::env::temp_dir().join(format!("block-id-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("anchor");
        assert!(BlockId::load(&path).unwrap().is_none());

        let id: BlockId = format!("604310:{HASH}").parse().unwrap();
        id.save(&path).unwrap();
        assert_eq!(BlockId::load(&path).unwrap(), Some(id));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
