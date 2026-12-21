use libp2p::swarm::ConnectionId;
use libp2p::PeerId;

use super::HeldStream;

/// A private peer's RPC stream, waiting for a stream to a full node to be opened for it.
pub(crate) struct WaitingStream {
    pub(crate) inbound: HeldStream,
    /// The full nodes asked so far, the last one still being asked.
    pub(crate) tried: Vec<PeerId>,
    /// The connection to the full node being asked.
    pub(crate) connection: ConnectionId,
}
