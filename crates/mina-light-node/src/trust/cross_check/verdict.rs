use mina_p2p_messages::v2::StateHash;
use serde::Serialize;

/// What one source said about the block the node compared.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum Verdict {
    /// The source has the same block at that height.
    Agrees,
    /// The source has another block at that height.
    Disagrees {
        #[serde(serialize_with = "serialize_state_hash")]
        theirs: StateHash,
    },
    /// The source did not answer, or does not have that height in its recent chain.
    Unavailable { reason: String },
}

fn serialize_state_hash<S: serde::Serializer>(hash: &StateHash, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(hash)
}
