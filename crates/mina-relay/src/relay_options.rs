use libp2p::identity::Keypair;

use crate::PrivatePeers;

/// What a node needs to relay for a hidden block producer. The default, a new key on every
/// start and no private peers, is how every node ran before.
#[derive(Clone, Debug, Default)]
pub struct RelayOptions {
    /// The node's libp2p key. `None` makes a new one, and so a new peer ID, on each start.
    pub key: Option<Keypair>,
    /// Peers the node relays for and never names to other peers.
    pub private_peers: PrivatePeers,
}
