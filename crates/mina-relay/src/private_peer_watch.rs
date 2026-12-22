use std::collections::HashSet;

use libp2p::{gossipsub, PeerId};

use crate::metrics::{MessageKind, RelayMetrics};
use crate::PrivatePeers;

/// Follows the private peers for logs and metrics: when they connect and lose their last
/// connection, and what they publish through the node. Names them by alias only.
pub(crate) struct PrivatePeerWatch {
    peers: PrivatePeers,
    connected: HashSet<PeerId>,
    metrics: RelayMetrics,
}

impl PrivatePeerWatch {
    pub(crate) fn new(peers: PrivatePeers, metrics: RelayMetrics) -> Self {
        metrics.private_peers.set(peers.iter().count() as i64);
        Self {
            peers,
            connected: HashSet::new(),
            metrics,
        }
    }

    /// A connection to `peer` was established.
    pub(crate) fn connection_established(&mut self, peer: PeerId) {
        let Some(alias) = self.peers.alias(&peer) else {
            return;
        };
        if self.connected.insert(peer) {
            log::info!("{alias} connected");
            self.count_connected();
        }
    }

    /// A connection to `peer` closed, leaving it `remaining` others.
    pub(crate) fn connection_closed(&mut self, peer: PeerId, remaining: u32) {
        let Some(alias) = self.peers.alias(&peer) else {
            return;
        };
        if remaining == 0 && self.connected.remove(&peer) {
            log::warn!("{alias} disconnected");
            self.metrics.private_peer_disconnects.inc();
            self.count_connected();
        }
    }

    /// A gossip message arrived. Counted if a private peer published it, whoever passed it
    /// on: a producer behind two relays also passes on what it gets from the other one.
    pub(crate) fn message(&self, message: &gossipsub::Message) {
        let Some(alias) = message.source.and_then(|source| self.peers.alias(&source)) else {
            return;
        };
        let kind = MessageKind::of(&message.data);
        self.metrics
            .private_peer_messages
            .get_or_create(&kind)
            .inc();
        if kind == MessageKind::Block {
            log::info!("{alias} published a block; passing it on");
        }
    }

    fn count_connected(&self) {
        let connected = self.connected.len() as i64;
        self.metrics.private_peers_connected.set(connected);
    }
}

#[cfg(test)]
mod tests {
    use libp2p::gossipsub::TopicHash;

    use super::*;
    use crate::PrivatePeer;

    fn watching(producer: PeerId) -> PrivatePeerWatch {
        let peers = PrivatePeers::new(vec![PrivatePeer {
            id: producer,
            addr: None,
        }]);
        PrivatePeerWatch::new(peers, RelayMetrics::default())
    }

    fn published_by(source: PeerId, tag: u8) -> gossipsub::Message {
        gossipsub::Message {
            source: Some(source),
            data: [[0; 8].as_slice(), &[tag]].concat(),
            sequence_number: Some(1),
            topic: TopicHash::from_raw("coda/consensus-messages/0.0.1"),
        }
    }

    #[test]
    fn counts_the_private_peers_it_relays_for() {
        let watch = watching(PeerId::random());
        assert_eq!(watch.metrics.private_peers.get(), 1);
        assert_eq!(watch.metrics.private_peers_connected.get(), 0);
    }

    #[test]
    fn a_private_peer_is_connected_until_its_last_connection_closes() {
        let producer = PeerId::random();
        let mut watch = watching(producer);
        watch.connection_established(producer);
        watch.connection_established(producer);
        assert_eq!(watch.metrics.private_peers_connected.get(), 1);
        watch.connection_closed(producer, 1);
        assert_eq!(watch.metrics.private_peers_connected.get(), 1);
        assert_eq!(watch.metrics.private_peer_disconnects.get(), 0);
        watch.connection_closed(producer, 0);
        assert_eq!(watch.metrics.private_peers_connected.get(), 0);
        assert_eq!(watch.metrics.private_peer_disconnects.get(), 1);
    }

    #[test]
    fn other_peers_are_not_counted() {
        let mut watch = watching(PeerId::random());
        let stranger = PeerId::random();
        watch.connection_established(stranger);
        watch.connection_closed(stranger, 0);
        assert_eq!(watch.metrics.private_peers_connected.get(), 0);
        assert_eq!(watch.metrics.private_peer_disconnects.get(), 0);
    }

    #[test]
    fn counts_what_a_private_peer_published_by_kind() {
        let producer = PeerId::random();
        let watch = watching(producer);
        watch.message(&published_by(producer, 0));
        watch.message(&published_by(producer, 2));
        watch.message(&published_by(producer, 2));
        watch.message(&published_by(PeerId::random(), 0));
        let count = |kind| {
            watch
                .metrics
                .private_peer_messages
                .get_or_create(&kind)
                .get()
        };
        assert_eq!(count(MessageKind::Block), 1);
        assert_eq!(count(MessageKind::TransactionPool), 2);
        assert_eq!(count(MessageKind::SnarkPool), 0);
    }
}
