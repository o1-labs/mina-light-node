use mina_p2p_messages::v2::StateHash;
use mina_verify::AncestryError;

use super::config::CHECKPOINT_VAR;

/// Why a verified block was not linked to the anchor, so not adopted.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum Unlinked {
    /// Its parent is not linked yet. Ask a peer for an ancestry proof.
    #[error("its parent is not linked to the anchor")]
    UnknownParent,
    /// No peer gave an ancestry proof for it.
    #[error("no ancestry proof: {0}")]
    ProofUnavailable(String),
    /// A peer's ancestry proof did not check out.
    #[error("bad ancestry proof: {0}")]
    BadProof(AncestryError),
    /// The proof does not reach back to the anchor: peers only prove a few hundred blocks.
    #[error(
        "the anchor at height {anchor} is older than peers can prove (their proof starts at \
         {oldest}); set a recent {var}",
        var = CHECKPOINT_VAR
    )]
    AnchorOutOfReach { oldest: u32, anchor: u32 },
    /// Its chain has the anchor's block, but at another height: the anchor's height is wrong.
    #[error(
        "its chain has the anchor's block at height {found}, not at {anchor}: the checkpoint's \
         height is wrong"
    )]
    AnchorAtOtherHeight { anchor: u32, found: u32 },
    /// Its chain has a different block at the anchor's height: it is not the anchored chain.
    #[error("its chain has {found} at the anchor's height {height}, not the anchor")]
    ConflictsWithAnchor { height: u32, found: StateHash },
    /// It is at or below the anchor's height and is not the anchor.
    #[error("it is at height {height}, not above the anchor at {anchor}")]
    NotAboveAnchor { height: u32, anchor: u32 },
    /// Its height does not fit the chain it links to.
    #[error("height {height} does not follow the linked chain (expected {expected})")]
    HeightMismatch { height: u32, expected: u32 },
}

impl Unlinked {
    /// Whether the block may link later: no peer answered this time. Every other refusal
    /// means the block, the proof or the anchor is wrong.
    pub fn is_transient(&self) -> bool {
        matches!(
            self,
            Unlinked::UnknownParent | Unlinked::ProofUnavailable(_)
        )
    }
}
