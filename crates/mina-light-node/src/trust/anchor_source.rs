use serde::Serialize;

/// Where the anchor came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AnchorSource {
    /// The operator's checkpoint ([`CHECKPOINT_VAR`](super::config::CHECKPOINT_VAR)).
    Checkpoint,
    /// The anchor the node saved when it last ran
    /// ([`ANCHOR_FILE_VAR`](super::config::ANCHOR_FILE_VAR)).
    Saved,
    /// [`FINALITY_DEPTH`](super::FINALITY_DEPTH) below the first block the node verified:
    /// trust on first use.
    FirstSeen,
}
