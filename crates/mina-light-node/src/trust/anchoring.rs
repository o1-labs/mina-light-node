use mina_p2p_messages::v2::StateHash;

use super::cross_check::CONFIRMATIONS;
use super::{AnchorSource, AnchoredChain, AnchoringStatus, BlockId, Unlinked, FINALITY_DEPTH};

/// The node's anchored chain, where its anchor came from, and the blocks it refused.
///
/// No I/O and no locking: [`AnchorGate`](super::AnchorGate) does those around it.
#[derive(Debug, Default)]
pub struct Anchoring {
    chain: Option<AnchoredChain>,
    source: Option<AnchorSource>,
    refused: u64,
    last_refusal: Option<String>,
    /// The anchor as last saved to (or read back from) the anchor file.
    saved: Option<BlockId>,
    /// The best tip, as last given to [`Anchoring::advance`].
    best: Option<StateHash>,
}

impl Anchoring {
    /// Start from the checkpoint or the saved anchor, whichever is higher. With neither,
    /// the anchor is picked [`FINALITY_DEPTH`] below the first verified block.
    pub fn start(checkpoint: Option<BlockId>, saved: Option<BlockId>) -> Self {
        let chosen = match (checkpoint, saved.clone()) {
            (Some(c), Some(s)) if s.height > c.height => Some((s, AnchorSource::Saved)),
            (Some(c), _) => Some((c, AnchorSource::Checkpoint)),
            (None, Some(s)) => Some((s, AnchorSource::Saved)),
            (None, None) => None,
        };
        Self {
            source: chosen.as_ref().map(|(_, source)| *source),
            chain: chosen.map(|(anchor, _)| AnchoredChain::new(anchor)),
            saved,
            ..Self::default()
        }
    }

    pub fn anchor(&self) -> Option<&BlockId> {
        self.chain.as_ref().map(AnchoredChain::anchor)
    }

    pub fn status(&self) -> AnchoringStatus {
        AnchoringStatus {
            anchor: self.anchor().cloned(),
            source: self.source,
            refused: self.refused,
            last_refusal: self.last_refusal.clone(),
        }
    }

    /// Admit a verified block if it links to the anchor through its parent.
    /// `Err(Unlinked::UnknownParent)` means: fetch its ancestry and call
    /// [`Anchoring::admit_with_ancestry`]. That is also how the first anchor is picked
    /// when there is none.
    pub fn admit(
        &mut self,
        hash: &StateHash,
        height: u32,
        parent: &StateHash,
    ) -> Result<(), Unlinked> {
        let Some(chain) = self.chain.as_mut() else {
            return Err(Unlinked::UnknownParent);
        };
        let linked = chain.link(hash, height, parent);
        self.record(linked)
    }

    /// Admit a verified block at `height` through its ancestry (see
    /// [`AnchoredChain::link_chain`]).
    ///
    /// With no anchor yet, the anchor becomes the block's ancestor [`FINALITY_DEPTH`] below
    /// it (or the oldest block of the proof, if that is shorter), not the block itself: the
    /// newest block may be on a fork that loses, but the forks of an honest chain meet
    /// within that depth.
    pub fn admit_with_ancestry(
        &mut self,
        ancestry: Result<Vec<StateHash>, Unlinked>,
        height: u32,
    ) -> Result<(), Unlinked> {
        let linked = ancestry.and_then(|ancestry| match self.chain.as_mut() {
            Some(chain) => chain.link_chain(&ancestry, height),
            None => {
                self.chain = Some(first_anchor(&ancestry, height)?);
                self.source = Some(AnchorSource::FirstSeen);
                Ok(())
            }
        });
        self.record(linked)
    }

    /// Move the anchor to [`FINALITY_DEPTH`] below the new best tip. The anchor stays
    /// until the chain has grown that far past it (see [`AnchoredChain::advance`]).
    pub fn advance(&mut self, best: &StateHash) {
        if let Some(chain) = self.chain.as_mut() {
            chain.advance(best, FINALITY_DEPTH);
            self.best = Some(best.clone());
        }
    }

    /// The block to cross-check: on the chain of the best tip, [`CONFIRMATIONS`] below it,
    /// or the anchor when fewer blocks are linked. `None` before the first best tip.
    pub fn block_to_compare(&self) -> Option<BlockId> {
        let chain = self.chain.as_ref()?;
        let best = self.best.as_ref()?;
        let height = chain
            .height_of(best)?
            .saturating_sub(CONFIRMATIONS)
            .max(chain.anchor().height);
        chain.ancestor_at(best, height)
    }

    /// The anchor, when it differs from what was last saved. Marks it saved.
    pub fn unsaved(&mut self) -> Option<BlockId> {
        let anchor = self.anchor()?.clone();
        if self.saved.as_ref() == Some(&anchor) {
            return None;
        }
        self.saved = Some(anchor.clone());
        Some(anchor)
    }

    /// Count a refusal. A missing parent is not one yet: the caller asks for the ancestry.
    fn record(&mut self, linked: Result<(), Unlinked>) -> Result<(), Unlinked> {
        match &linked {
            Err(Unlinked::UnknownParent) | Ok(()) => {}
            Err(why) => {
                self.refused += 1;
                self.last_refusal = Some(why.to_string());
            }
        }
        linked
    }
}

/// The anchored chain for a node that had no anchor: anchored [`FINALITY_DEPTH`] below the
/// block at `height` whose ancestry is `ancestry`, with the block linked.
fn first_anchor(ancestry: &[StateHash], height: u32) -> Result<AnchoredChain, Unlinked> {
    let depth = ancestry
        .len()
        .saturating_sub(1)
        .min(FINALITY_DEPTH as usize);
    let anchor_index = ancestry
        .len()
        .checked_sub(1 + depth)
        .ok_or_else(|| Unlinked::ProofUnavailable("empty ancestry proof".into()))?;
    let anchor_height = height
        .checked_sub(depth as u32)
        .ok_or(Unlinked::HeightMismatch {
            height,
            expected: depth as u32,
        })?;
    let mut chain = AnchoredChain::new(BlockId {
        height: anchor_height,
        state_hash: ancestry[anchor_index].clone(),
    });
    chain.link_chain(ancestry, height)?;
    Ok(chain)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trust::testing::{block, hash};

    #[test]
    fn starts_from_the_higher_of_the_checkpoint_and_the_saved_anchor() {
        let pick = |c, s| {
            let status = Anchoring::start(c, s).status();
            (status.anchor.map(|b| b.height), status.source)
        };
        assert_eq!(pick(None, None), (None, None));
        assert_eq!(
            pick(Some(block(100)), None),
            (Some(100), Some(AnchorSource::Checkpoint))
        );
        assert_eq!(
            pick(Some(block(100)), Some(block(200))),
            (Some(200), Some(AnchorSource::Saved))
        );
        assert_eq!(
            pick(Some(block(300)), Some(block(200))),
            (Some(300), Some(AnchorSource::Checkpoint))
        );
    }

    #[test]
    fn without_an_anchor_it_is_picked_final_depth_below_the_first_block() {
        let mut anchoring = Anchoring::start(None, None);
        assert_eq!(
            anchoring.admit(&hash(1000), 1000, &hash(999)),
            Err(Unlinked::UnknownParent),
            "it needs the ancestry to pick the anchor"
        );

        let ancestry: Vec<StateHash> = (410..=1000).map(hash).collect();
        assert_eq!(anchoring.admit_with_ancestry(Ok(ancestry), 1000), Ok(()));
        assert_eq!(anchoring.anchor(), Some(&block(710)));
        assert_eq!(anchoring.status().source, Some(AnchorSource::FirstSeen));
        assert_eq!(anchoring.admit(&hash(1001), 1001, &hash(1000)), Ok(()));
        // A sibling of the first block, on another fork, still links: its parent is linked.
        assert_eq!(anchoring.admit(&hash(5000), 1000, &hash(999)), Ok(()));
    }

    #[test]
    fn with_a_short_ancestry_the_first_anchor_is_its_oldest_block() {
        let mut anchoring = Anchoring::start(None, None);
        let ancestry: Vec<StateHash> = (995..=1000).map(hash).collect();
        anchoring.admit_with_ancestry(Ok(ancestry), 1000).unwrap();
        assert_eq!(anchoring.anchor(), Some(&block(995)));
    }

    #[test]
    fn refusals_are_counted_but_a_missing_parent_is_not() {
        let mut anchoring = Anchoring::start(Some(block(100)), None);
        assert_eq!(
            anchoring.admit(&hash(500), 105, &hash(499)),
            Err(Unlinked::UnknownParent)
        );
        assert_eq!(anchoring.status().refused, 0);

        let refused = anchoring.admit_with_ancestry(Ok((700..=1290).map(hash).collect()), 1290);
        assert!(matches!(refused, Err(Unlinked::AnchorOutOfReach { .. })));
        let status = anchoring.status();
        assert_eq!(status.refused, 1);
        assert!(status
            .last_refusal
            .unwrap()
            .contains("older than peers can prove"));
    }

    #[test]
    fn the_anchor_is_reported_unsaved_once_per_change() {
        let mut fresh = Anchoring::start(Some(block(100)), None);
        assert_eq!(fresh.unsaved(), Some(block(100)));
        assert_eq!(fresh.unsaved(), None);

        let mut restarted = Anchoring::start(None, Some(block(100)));
        assert_eq!(restarted.unsaved(), None, "it was read from the file");
        for h in 101..=400u64 {
            restarted.admit(&hash(h), h as u32, &hash(h - 1)).unwrap();
        }
        restarted.advance(&hash(400));
        assert_eq!(restarted.unsaved(), Some(block(110)));
    }

    #[test]
    fn compares_a_block_ten_below_the_best_tip_or_the_anchor() {
        let mut anchoring = Anchoring::start(Some(block(100)), None);
        assert_eq!(anchoring.block_to_compare(), None, "no best tip yet");
        for h in 101..=130u64 {
            anchoring.admit(&hash(h), h as u32, &hash(h - 1)).unwrap();
        }
        anchoring.advance(&hash(105));
        assert_eq!(anchoring.block_to_compare(), Some(block(100)));
        anchoring.advance(&hash(130));
        assert_eq!(anchoring.block_to_compare(), Some(block(120)));
    }

    #[test]
    fn the_status_gives_its_metrics() {
        let mut anchoring = Anchoring::start(None, None);
        let names =
            |a: &Anchoring| -> Vec<&str> { a.status().metrics().iter().map(|m| m.name).collect() };
        assert_eq!(names(&anchoring), ["mina_light_node_unanchored_total"]);

        anchoring
            .admit_with_ancestry(Ok((990..=1000).map(hash).collect()), 1000)
            .unwrap();
        assert_eq!(
            names(&anchoring),
            [
                "mina_light_node_unanchored_total",
                "mina_light_node_anchor_height"
            ]
        );
    }
}
