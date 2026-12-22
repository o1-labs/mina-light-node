use libp2p::identity::Keypair;

use crate::{P2pRegistry, PrivatePeers};

/// What a node needs to relay for a hidden block producer, and where its p2p metrics go.
/// The default, a new key on every start, no private peers and no metrics shown, is how
/// every node ran before.
#[derive(Clone, Debug, Default)]
pub struct RelayOptions {
    /// The node's libp2p key. `None` makes a new one, and so a new peer ID, on each start.
    pub key: Option<Keypair>,
    /// Peers the node relays for and never names to other peers.
    pub private_peers: PrivatePeers,
    /// Where the metrics of each swarm the node builds are published. `None` keeps them to
    /// the swarm.
    pub p2p_metrics: Option<P2pRegistry>,
}
