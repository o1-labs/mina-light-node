use libp2p::PeerId;

use crate::PrivatePeer;

/// The peers a node never names. Empty by default: the node then behaves as it always did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrivatePeers(Vec<PrivatePeer>);

impl PrivatePeers {
    pub fn new(peers: Vec<PrivatePeer>) -> Self {
        Self(peers)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn contains(&self, id: &PeerId) -> bool {
        self.0.iter().any(|peer| &peer.id == id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &PrivatePeer> {
        self.0.iter()
    }
}
