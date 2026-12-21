use libp2p::PeerId;

use super::HeldStream;

/// A private peer's RPC stream and the stream opened for it to a full node, ready for
/// [`super::pipe`].
#[derive(Debug)]
pub(crate) struct RpcPair {
    pub(crate) from_private: HeldStream,
    pub(crate) to_upstream: HeldStream,
    pub(crate) upstream: PeerId,
}
