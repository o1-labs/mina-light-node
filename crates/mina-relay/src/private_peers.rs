use libp2p::PeerId;

use crate::{PrivatePeer, PrivatePeerAlias};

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

    /// What logs and metrics call `id`, if it is a private peer.
    pub fn alias(&self, id: &PeerId) -> Option<PrivatePeerAlias> {
        self.0
            .iter()
            .position(|peer| &peer.id == id)
            .map(PrivatePeerAlias::at)
    }

    /// Each private peer's ID and what logs and metrics call it instead.
    pub fn aliases(&self) -> impl Iterator<Item = (PeerId, PrivatePeerAlias)> + '_ {
        self.0
            .iter()
            .enumerate()
            .map(|(index, peer)| (peer.id, PrivatePeerAlias::at(index)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_private_peers_by_their_place_in_the_list() {
        let [first, second, stranger] = [PeerId::random(), PeerId::random(), PeerId::random()];
        let peers = PrivatePeers::new(vec![
            PrivatePeer {
                id: first,
                addr: None,
            },
            PrivatePeer {
                id: second,
                addr: None,
            },
        ]);
        assert_eq!(peers.alias(&first).unwrap().to_string(), "private-peer-1");
        assert_eq!(peers.alias(&second).unwrap().to_string(), "private-peer-2");
        assert_eq!(peers.alias(&stranger), None);
        let aliases: Vec<_> = peers
            .aliases()
            .map(|(id, alias)| (id, alias.to_string()))
            .collect();
        assert_eq!(
            aliases,
            [
                (first, "private-peer-1".to_string()),
                (second, "private-peer-2".to_string())
            ]
        );
    }
}
