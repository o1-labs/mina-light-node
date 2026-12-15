mod placed_proof;

use std::collections::BTreeMap;

use mina_p2p_messages::v2::StateHash;

use super::{BlockId, Unlinked};
use placed_proof::PlacedProof;

/// How far below the best tip the anchor sits. Mina's `k`: a block this deep is final, and
/// the OCaml node never switches to a chain that forks below it.
pub const FINALITY_DEPTH: u32 = 290;

#[derive(Clone, Debug)]
struct Link {
    height: u32,
    parent: StateHash,
}

/// A trusted block (the anchor) and every block the node has linked to it by hash.
///
/// A block is linked when its parent is, or when a peer's ancestry proof leads from the
/// anchor to it. Both rest on the state hash alone, not on the blockchain SNARK, so a
/// forged proof cannot put a block from another history here. The node adopts only linked
/// tips, which means it never rewrites history below the anchor.
#[derive(Clone, Debug)]
pub struct AnchoredChain {
    anchor: BlockId,
    /// Every linked block except the anchor itself.
    links: BTreeMap<StateHash, Link>,
}

impl AnchoredChain {
    pub fn new(anchor: BlockId) -> Self {
        Self {
            anchor,
            links: BTreeMap::new(),
        }
    }

    pub fn anchor(&self) -> &BlockId {
        &self.anchor
    }

    /// Number of linked blocks, the anchor included.
    pub fn len(&self) -> usize {
        self.links.len() + 1
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    /// The height of a linked block.
    pub fn height_of(&self, hash: &StateHash) -> Option<u32> {
        if *hash == self.anchor.state_hash {
            return Some(self.anchor.height);
        }
        self.links.get(hash).map(|link| link.height)
    }

    pub fn is_linked(&self, hash: &StateHash) -> bool {
        self.height_of(hash).is_some()
    }

    /// Link a block through its parent, which must be linked already.
    pub fn link(
        &mut self,
        hash: &StateHash,
        height: u32,
        parent: &StateHash,
    ) -> Result<(), Unlinked> {
        if self.is_linked(hash) {
            return Ok(());
        }
        let parent_height = self.height_of(parent).ok_or(Unlinked::UnknownParent)?;
        if height != parent_height + 1 {
            return Err(Unlinked::HeightMismatch {
                height,
                expected: parent_height + 1,
            });
        }
        self.insert(hash.clone(), height, parent.clone());
        Ok(())
    }

    /// Link a block through an ancestry proof. `chain` is every state hash from the
    /// proof's oldest block to the block itself, as `mina_verify::verify_transition_chain`
    /// returns it, and `height` is the block's height.
    ///
    /// The proof joins the linked blocks at its newest linked block; the blocks after that
    /// are linked one by one.
    pub fn link_chain(&mut self, chain: &[StateHash], height: u32) -> Result<(), Unlinked> {
        let proof = PlacedProof::new(chain, height)?;
        if self.is_linked(proof.newest()) {
            return Ok(());
        }
        if height <= self.anchor.height {
            return Err(Unlinked::NotAboveAnchor {
                height,
                anchor: self.anchor.height,
            });
        }
        let joined_at = self.join_height(&proof)?;
        for (height, hash, parent) in proof.above(joined_at) {
            self.insert(hash.clone(), height, parent.clone());
        }
        Ok(())
    }

    /// The height where `proof` joins the linked blocks: that of its newest linked block,
    /// which must sit at the height the chain knows it at.
    fn join_height(&self, proof: &PlacedProof) -> Result<u32, Unlinked> {
        let newest_linked = proof
            .newest_first()
            .find_map(|(claimed, hash)| Some((hash, claimed, self.height_of(hash)?)));
        let Some((hash, claimed, known)) = newest_linked else {
            return Err(self.why_not_joined(proof));
        };
        if claimed == known {
            Ok(known)
        } else if *hash == self.anchor.state_hash {
            Err(Unlinked::AnchorAtOtherHeight {
                anchor: known,
                found: claimed,
            })
        } else {
            Err(Unlinked::HeightMismatch {
                height: claimed,
                expected: known,
            })
        }
    }

    /// Why a proof with no linked block cannot join: it has another block at the anchor's
    /// height, or it does not reach that far back.
    fn why_not_joined(&self, proof: &PlacedProof) -> Unlinked {
        match proof.at_height(self.anchor.height) {
            Some(found) => Unlinked::ConflictsWithAnchor {
                height: self.anchor.height,
                found: found.clone(),
            },
            None => Unlinked::AnchorOutOfReach {
                oldest: proof.oldest(),
                anchor: self.anchor.height,
            },
        }
    }

    /// The ancestor of the linked block `hash` at `height`, following parent links.
    pub fn ancestor_at(&self, hash: &StateHash, height: u32) -> Option<BlockId> {
        let mut current = hash.clone();
        loop {
            let current_height = self.height_of(&current)?;
            if current_height == height {
                return Some(BlockId {
                    height,
                    state_hash: current,
                });
            }
            if current_height < height {
                return None;
            }
            current = self.links.get(&current)?.parent.clone();
        }
    }

    /// Move the anchor up to the ancestor of `best` that is `depth` blocks below it, and
    /// forget every block that does not descend from the new anchor.
    ///
    /// Returns the new anchor. `None` means the anchor stays and nothing changes: `best` is
    /// not linked, or is not yet more than `depth` blocks above the anchor. That is the
    /// usual case, until the chain has grown `depth` blocks past the anchor.
    pub fn advance(&mut self, best: &StateHash, depth: u32) -> Option<BlockId> {
        let anchor = self.next_anchor(best, depth)?;
        self.links = self.descendants_of(&anchor);
        self.anchor = anchor.clone();
        Some(anchor)
    }

    /// The ancestor of `best` `depth` blocks below it, if that is above the anchor.
    fn next_anchor(&self, best: &StateHash, depth: u32) -> Option<BlockId> {
        let height = self.height_of(best)?.checked_sub(depth)?;
        if height <= self.anchor.height {
            return None;
        }
        self.ancestor_at(best, height)
    }

    /// The linked blocks above `anchor` that descend from it.
    fn descendants_of(&self, anchor: &BlockId) -> BTreeMap<StateHash, Link> {
        let descends =
            |hash: &StateHash| self.ancestor_at(hash, anchor.height).as_ref() == Some(anchor);
        self.links
            .iter()
            .filter(|(hash, link)| link.height > anchor.height && descends(hash))
            .map(|(hash, link)| (hash.clone(), link.clone()))
            .collect()
    }

    fn insert(&mut self, hash: StateHash, height: u32, parent: StateHash) {
        self.links.insert(hash, Link { height, parent });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trust::testing::{block_at, hash};

    /// An anchor at height 100 (hash 100) and its descendants 101..=end, hash = height.
    fn chain_to(end: u32) -> AnchoredChain {
        let mut chain = AnchoredChain::new(block_at(100, 100));
        for h in 101..=end {
            chain.link(&hash(h as u64), h, &hash(h as u64 - 1)).unwrap();
        }
        chain
    }

    #[test]
    fn links_a_child_of_a_linked_block() {
        let chain = chain_to(103);
        assert_eq!(chain.height_of(&hash(103)), Some(103));
        assert_eq!(chain.len(), 4);
    }

    #[test]
    fn refuses_a_block_whose_parent_is_unknown_or_whose_height_is_wrong() {
        let mut chain = chain_to(101);
        assert_eq!(
            chain.link(&hash(500), 103, &hash(499)),
            Err(Unlinked::UnknownParent)
        );
        assert_eq!(
            chain.link(&hash(500), 105, &hash(101)),
            Err(Unlinked::HeightMismatch {
                height: 105,
                expected: 102
            })
        );
    }

    #[test]
    fn a_proof_from_below_the_anchor_links_the_rest_of_its_chain() {
        let mut chain = AnchoredChain::new(block_at(100, 100));
        let proof: Vec<StateHash> = (95..=110).map(hash).collect();

        chain.link_chain(&proof, 110).unwrap();
        assert_eq!(chain.height_of(&hash(110)), Some(110));
        assert_eq!(chain.height_of(&hash(96)), None, "nothing below the anchor");
        assert_eq!(chain.len(), 11);
    }

    #[test]
    fn a_proof_that_reaches_a_linked_block_links_the_gap() {
        let mut chain = chain_to(105);
        // Blocks 106..=108 never arrived; the proof for 109 starts at 104.
        let proof: Vec<StateHash> = (104..=109).map(hash).collect();

        chain.link_chain(&proof, 109).unwrap();
        assert_eq!(chain.height_of(&hash(107)), Some(107));
    }

    #[test]
    fn a_chain_with_another_block_at_the_anchors_height_is_refused() {
        let mut chain = AnchoredChain::new(block_at(100, 100));
        // A history that forks at 98: its block at height 100 is hash 9100.
        let proof: Vec<StateHash> = [hash(98), hash(999), hash(9100), hash(9101)].to_vec();

        assert_eq!(
            chain.link_chain(&proof, 101),
            Err(Unlinked::ConflictsWithAnchor {
                height: 100,
                found: hash(9100)
            })
        );
        assert_eq!(chain.len(), 1);
    }

    #[test]
    fn a_proof_that_starts_above_the_anchor_cannot_link() {
        let mut chain = AnchoredChain::new(block_at(100, 100));
        let proof: Vec<StateHash> = (700..=1290).map(hash).collect();

        assert_eq!(
            chain.link_chain(&proof, 1290),
            Err(Unlinked::AnchorOutOfReach {
                oldest: 700,
                anchor: 100
            })
        );
    }

    #[test]
    fn an_anchor_given_with_the_wrong_height_is_named_as_such() {
        // The anchor's block is really at height 101.
        let mut chain = AnchoredChain::new(block_at(100, 101));
        let proof: Vec<StateHash> = (95..=110).map(hash).collect();

        assert_eq!(
            chain.link_chain(&proof, 110),
            Err(Unlinked::AnchorAtOtherHeight {
                anchor: 100,
                found: 101
            })
        );
    }

    #[test]
    fn a_block_at_or_below_the_anchor_is_refused() {
        let mut chain = AnchoredChain::new(block_at(100, 100));
        assert_eq!(
            chain.link_chain(&[hash(1), hash(2)], 100),
            Err(Unlinked::NotAboveAnchor {
                height: 100,
                anchor: 100
            })
        );
    }

    #[test]
    fn a_proof_whose_heights_disagree_with_the_linked_chain_is_refused() {
        let mut chain = chain_to(105);
        // Claims to end at 120 but reaches block 104 after only five steps.
        let proof: Vec<StateHash> =
            [hash(104), hash(800), hash(801), hash(802), hash(803)].to_vec();

        assert_eq!(
            chain.link_chain(&proof, 120),
            Err(Unlinked::HeightMismatch {
                height: 116,
                expected: 104
            })
        );
    }

    #[test]
    fn advancing_moves_the_anchor_and_drops_forks_below_it() {
        let mut chain = chain_to(110);
        // A fork off block 102: 103' and 104'.
        chain.link(&hash(1103), 103, &hash(102)).unwrap();
        chain.link(&hash(1104), 104, &hash(1103)).unwrap();

        let anchor = chain.advance(&hash(110), 5).unwrap();
        assert_eq!(anchor, block_at(105, 105));
        assert_eq!(chain.anchor(), &block_at(105, 105));
        assert!(
            !chain.is_linked(&hash(1104)),
            "the fork is below the new anchor"
        );
        assert!(!chain.is_linked(&hash(104)));
        assert!(chain.is_linked(&hash(110)));
        assert_eq!(chain.len(), 6);

        // A child of the forgotten fork no longer links.
        assert_eq!(
            chain.link(&hash(1105), 105, &hash(1104)),
            Err(Unlinked::UnknownParent)
        );
        // Not deep enough to move again.
        assert_eq!(chain.advance(&hash(110), 5), None);
    }

    #[test]
    fn ancestors_are_found_by_height() {
        let chain = chain_to(110);
        assert_eq!(chain.ancestor_at(&hash(110), 104), Some(block_at(104, 104)));
        assert_eq!(chain.ancestor_at(&hash(110), 100), Some(block_at(100, 100)));
        assert_eq!(chain.ancestor_at(&hash(110), 99), None);
    }
}
