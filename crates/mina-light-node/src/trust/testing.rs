//! Made-up blocks for the trust tests.

use mina_p2p_messages::bigint::BigInt;
use mina_p2p_messages::v2::{DataHashLibStateHashStableV1, StateHash};

use super::BlockId;

/// A distinct, made-up state hash. The trust checks only compare hashes, so any will do.
pub fn hash(n: u64) -> StateHash {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&n.to_le_bytes());
    DataHashLibStateHashStableV1(BigInt::from_bytes(bytes)).into()
}

/// The block at `height` whose hash is `hash(n)`.
pub fn block_at(height: u32, n: u64) -> BlockId {
    BlockId {
        height,
        state_hash: hash(n),
    }
}

/// The block at `height` whose hash is `hash(height)`.
pub fn block(height: u32) -> BlockId {
    block_at(height, height.into())
}
