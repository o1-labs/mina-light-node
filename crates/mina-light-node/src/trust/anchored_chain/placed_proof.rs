use mina_p2p_messages::v2::StateHash;

use crate::trust::Unlinked;

/// An ancestry proof placed at its heights: block `i` of the proof is at `oldest + i`.
pub(super) struct PlacedProof<'a> {
    hashes: &'a [StateHash],
    oldest: u32,
}

impl<'a> PlacedProof<'a> {
    /// Place `hashes`, oldest first, whose newest block is at `height`.
    pub fn new(hashes: &'a [StateHash], height: u32) -> Result<Self, Unlinked> {
        let span = hashes
            .len()
            .checked_sub(1)
            .ok_or_else(|| Unlinked::ProofUnavailable("empty ancestry proof".into()))?
            as u32;
        let oldest = height.checked_sub(span).ok_or(Unlinked::HeightMismatch {
            height,
            expected: span,
        })?;
        Ok(Self { hashes, oldest })
    }

    pub fn oldest(&self) -> u32 {
        self.oldest
    }

    /// The block the proof is for.
    pub fn newest(&self) -> &StateHash {
        &self.hashes[self.hashes.len() - 1]
    }

    /// Every block with its height, newest first.
    pub fn newest_first(&self) -> impl Iterator<Item = (u32, &'a StateHash)> + '_ {
        (0..self.hashes.len())
            .rev()
            .map(|i| (self.oldest + i as u32, &self.hashes[i]))
    }

    /// The block at `height`, if the proof covers it.
    pub fn at_height(&self, height: u32) -> Option<&'a StateHash> {
        let index = height.checked_sub(self.oldest)?;
        self.hashes.get(index as usize)
    }

    /// Every block above `height` with its height and parent, oldest first.
    pub fn above(
        &self,
        height: u32,
    ) -> impl Iterator<Item = (u32, &'a StateHash, &'a StateHash)> + '_ {
        let first = (height + 1).saturating_sub(self.oldest).max(1) as usize;
        (first..self.hashes.len())
            .map(|i| (self.oldest + i as u32, &self.hashes[i], &self.hashes[i - 1]))
    }
}
