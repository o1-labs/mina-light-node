//! What the node trusts beyond the blockchain proof.
//!
//! The proof alone is only as strong as the proof system. A node that relies on nothing
//! else would accept a forged history from anyone able to forge proofs (for example with a
//! quantum computer, which breaks the curves Mina's proofs and signatures use).
//!
//! Anchoring does not depend on the proof: the node starts from a block it trusts (a
//! configured checkpoint, the anchor it saved last time, or one below the first block it
//! verified) and adopts only tips it can link to that block by hash ([`AnchorGate`]). The
//! anchor follows the chain [`FINALITY_DEPTH`] blocks behind the tip, so history below it
//! is never rewritten.
//!
//! Cross-checking ([`cross_check`]) compares a recent block of the anchored chain with what
//! other nodes report, and says so when they disagree.

mod anchor_gate;
mod anchor_source;
mod anchored_chain;
mod anchoring;
mod anchoring_status;
mod block_id;
pub mod config;
pub mod cross_check;
#[cfg(test)]
mod testing;
mod unlinked;

pub use anchor_gate::AnchorGate;
pub use anchor_source::AnchorSource;
pub use anchored_chain::{AnchoredChain, FINALITY_DEPTH};
pub use anchoring::Anchoring;
pub use anchoring_status::AnchoringStatus;
pub use block_id::{BlockId, BlockIdError};
pub use config::{AnchorConfig, ConfigError, CrossCheckConfig};
pub use unlinked::Unlinked;
