use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use mina_p2p_messages::v2::StateHash;
use mina_relay::rpc_net::fetch_transition_chain_proof;
use mina_verify::{verify_transition_chain, VerifiedTip};

use super::{
    AnchorConfig, Anchoring, AnchoringStatus, BlockId, ConfigError, Unlinked, FINALITY_DEPTH,
};

/// How long to wait for a peer's ancestry proof.
const PROOF_DEADLINE: Duration = Duration::from_secs(30);

/// The second gate a verified tip passes before the node adopts it: it must link by hash
/// to the anchor. Shared between the block worker and the HTTP handlers.
pub struct AnchorGate {
    anchoring: Mutex<Anchoring>,
    anchor_file: Option<PathBuf>,
    chain_id: &'static str,
    peers: &'static [&'static str],
}

impl AnchorGate {
    /// Start from the configured checkpoint or the saved anchor (see [`Anchoring::start`]).
    /// `chain_id` and `peers` are where ancestry proofs are asked for.
    pub fn open(
        config: AnchorConfig,
        chain_id: &'static str,
        peers: &'static [&'static str],
    ) -> Result<Self, ConfigError> {
        let saved = config.saved_anchor()?;
        let anchoring = Anchoring::start(config.checkpoint, saved);
        match anchoring.status() {
            AnchoringStatus {
                anchor: Some(anchor),
                source: Some(source),
                ..
            } => log::info!("anchor {anchor} ({source:?})"),
            _ => log::warn!(
                "no checkpoint or saved anchor: the anchor will be picked below the first verified block"
            ),
        }
        Ok(Self {
            anchoring: Mutex::new(anchoring),
            anchor_file: config.anchor_file,
            chain_id,
            peers,
        })
    }

    /// Admit a verified tip if it links by hash to the anchor, asking a peer for an
    /// ancestry proof when its parent is not linked yet. Blocks the calling thread on the
    /// runtime `rt` for the network call, which runs without the lock held. A refusal is
    /// logged, counted and returned.
    pub fn admit(&self, rt: &tokio::runtime::Handle, tip: &VerifiedTip) -> Result<(), Unlinked> {
        let parent = &tip.header().protocol_state.previous_state_hash;
        self.admit_block(rt, tip.state_hash(), tip.height(), parent)
    }

    fn admit_block(
        &self,
        rt: &tokio::runtime::Handle,
        hash: &StateHash,
        height: u32,
        parent: &StateHash,
    ) -> Result<(), Unlinked> {
        let had_anchor = self.lock().anchor().is_some();
        // Its own statement, so the lock is released before the network call and before
        // the next `lock()`: a guard in a `match` scrutinee would live through every arm.
        let through_parent = self.lock().admit(hash, height, parent);
        let admitted = match through_parent {
            Err(Unlinked::UnknownParent) => {
                let ancestry = rt.block_on(self.fetch_ancestry(hash));
                self.lock().admit_with_ancestry(ancestry, height)
            }
            linked => linked,
        };
        match &admitted {
            Ok(()) if !had_anchor => self.log_first_anchor(),
            Ok(()) => {}
            Err(why) if why.is_transient() => log::info!("not adopting h{height} {hash}: {why}"),
            Err(why) => log::warn!("not adopting h{height} {hash}: {why}"),
        }
        self.save();
        admitted
    }

    /// Move the anchor along with the new best tip, and save it when it moves.
    pub fn advance(&self, best: &StateHash) {
        self.lock().advance(best);
        self.save();
    }

    pub fn status(&self) -> AnchoringStatus {
        self.lock().status()
    }

    /// The block of the anchored chain to cross-check (see [`Anchoring::block_to_compare`]).
    pub fn block_to_compare(&self) -> Option<BlockId> {
        self.lock().block_to_compare()
    }

    /// Ask a peer to prove where `target` comes from, and check the proof. Returns every
    /// state hash from the proof's oldest block to `target`.
    async fn fetch_ancestry(&self, target: &StateHash) -> Result<Vec<StateHash>, Unlinked> {
        let (init, body_hashes) =
            fetch_transition_chain_proof(self.chain_id, self.peers, target, PROOF_DEADLINE)
                .await
                .map_err(Unlinked::ProofUnavailable)?
                .ok_or_else(|| {
                    Unlinked::ProofUnavailable("the peer does not have this block".into())
                })?;
        verify_transition_chain(target, &init, &body_hashes).map_err(Unlinked::BadProof)
    }

    /// Save the anchor to the anchor file, if there is one and the anchor changed.
    fn save(&self) {
        let Some(path) = &self.anchor_file else {
            return;
        };
        let Some(anchor) = self.lock().unsaved() else {
            return;
        };
        match anchor.save(path) {
            Ok(()) => log::debug!("saved the anchor {anchor}"),
            Err(e) => log::warn!("could not save the anchor: {e}"),
        }
    }

    fn log_first_anchor(&self) {
        if let Some(anchor) = self.lock().anchor() {
            log::warn!(
                "no checkpoint: trusting {anchor}, up to {FINALITY_DEPTH} blocks below the first verified block, as the anchor"
            );
        }
    }

    /// The anchoring state. A panic elsewhere while it was locked leaves it usable: every
    /// change to it either completes or leaves only valid links, so the lock is recovered
    /// rather than failing every later caller.
    fn lock(&self) -> MutexGuard<'_, Anchoring> {
        self.anchoring
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{mpsc, Arc};

    use super::*;
    use crate::trust::testing::hash;

    #[test]
    fn a_block_that_needs_its_ancestry_does_not_hold_the_lock() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        // No anchor yet, so the block needs its ancestry; the peer address is not one, so
        // the fetch fails at once.
        let gate = Arc::new(
            AnchorGate::open(AnchorConfig::default(), "chain-id", &["not-a-multiaddr"]).unwrap(),
        );
        let (done, result) = mpsc::channel();
        let (worker_gate, handle) = (gate.clone(), rt.handle().clone());
        std::thread::spawn(move || {
            let admitted = worker_gate.admit_block(&handle, &hash(1000), 1000, &hash(999));
            done.send(admitted).unwrap();
        });

        let admitted = result
            .recv_timeout(Duration::from_secs(10))
            .expect("admit_block returned");
        assert!(matches!(admitted, Err(Unlinked::ProofUnavailable(_))));
        assert_eq!(gate.status().refused, 1);
    }
}
