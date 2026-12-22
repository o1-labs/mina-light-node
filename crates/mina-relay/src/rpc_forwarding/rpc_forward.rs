use std::collections::{HashMap, HashSet, VecDeque};
use std::task::{Context, Poll};

use libp2p::core::Endpoint;
use libp2p::swarm::behaviour::ConnectionEstablished;
use libp2p::swarm::{
    ConnectionClosed, ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, NotifyHandler,
    PollParameters, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
};
use libp2p::{Multiaddr, PeerId};

use super::{ForwardHandler, HandlerEvent, HeldStream, OpenUpstream, RpcPair, WaitingStream};
use crate::metrics::{RpcMetrics, StreamOutcome, UpstreamAttempt};
use crate::PrivatePeers;

/// How many full nodes to ask for one stream before giving up on it.
const MAX_TRIES: usize = 3;

/// Forwards each RPC stream a private peer opens to a full node this node is connected to,
/// and hands the two streams to the swarm's owner as an [`RpcPair`] to pipe.
///
/// Every stream goes to the same full node while it takes them, so a producer catching up
/// gets one consistent view of the chain. Another is asked when it refuses one or leaves.
pub(crate) struct RpcForward {
    private: HashSet<PeerId>,
    /// Connections to peers that are not private, oldest first: where streams go.
    upstreams: Vec<(PeerId, ConnectionId)>,
    /// The full node that took the last stream.
    preferred: Option<PeerId>,
    waiting: HashMap<u64, WaitingStream>,
    next_id: u64,
    actions: VecDeque<ToSwarm<RpcPair, OpenUpstream>>,
    metrics: RpcMetrics,
}

impl RpcForward {
    pub(crate) fn new(private: &PrivatePeers, metrics: RpcMetrics) -> Self {
        Self {
            private: private.iter().map(|peer| peer.id).collect(),
            upstreams: Vec::new(),
            preferred: None,
            waiting: HashMap::new(),
            next_id: 0,
            actions: VecDeque::new(),
            metrics,
        }
    }

    /// Shows how many distinct full nodes streams can be forwarded to.
    fn count_full_nodes(&self) {
        let mut peers: Vec<PeerId> = self.upstreams.iter().map(|(peer, _)| *peer).collect();
        peers.sort_unstable();
        peers.dedup();
        self.metrics.full_nodes.set(peers.len() as i64);
    }

    /// No full node took a private peer's stream: it is dropped, and the private peer
    /// sees its call fail.
    fn drop_stream(&self, why: &str) {
        log::warn!("dropped a private peer's RPC stream: {why}");
        self.metrics
            .streams
            .get_or_create(&StreamOutcome::Dropped)
            .inc();
    }

    /// The preferred full node if it is not tried yet, else the oldest connection to one
    /// that is not.
    fn next_upstream(&self, tried: &[PeerId]) -> Option<(PeerId, ConnectionId)> {
        let untried = |peer: &PeerId| !tried.contains(peer);
        let connection_to = |peer: PeerId| self.upstreams.iter().find(|(p, _)| *p == peer);
        self.preferred
            .filter(untried)
            .and_then(connection_to)
            .or_else(|| self.upstreams.iter().find(|(peer, _)| untried(peer)))
            .copied()
    }

    /// Ask a full node not tried yet to take the stream, or drop it, which the private
    /// peer sees as a failed call, when none is left.
    fn forward(&mut self, id: u64, inbound: HeldStream, mut tried: Vec<PeerId>) {
        if tried.len() >= MAX_TRIES {
            self.drop_stream("the full nodes asked refused it");
            return;
        }
        let Some((peer, connection)) = self.next_upstream(&tried) else {
            self.drop_stream("no full node left to ask");
            return;
        };
        tried.push(peer);
        self.waiting.insert(
            id,
            WaitingStream {
                inbound,
                tried,
                connection,
            },
        );
        self.actions.push_back(ToSwarm::NotifyHandler {
            peer_id: peer,
            handler: NotifyHandler::One(connection),
            event: OpenUpstream(id),
        });
    }

    fn handler_for(&self, peer: &PeerId) -> ForwardHandler {
        ForwardHandler::new(self.private.contains(peer))
    }

    fn connection_closed(&mut self, peer: PeerId, connection: ConnectionId) {
        self.upstreams.retain(|&up| up != (peer, connection));
        self.count_full_nodes();
        if self.preferred == Some(peer) && !self.upstreams.iter().any(|(p, _)| *p == peer) {
            self.preferred = None;
        }
        // The streams being opened on that connection never will be: ask another node.
        let stranded: Vec<u64> = self
            .waiting
            .iter()
            .filter(|(_, waiting)| waiting.connection == connection)
            .map(|(&id, _)| id)
            .collect();
        for id in stranded {
            if let Some(waiting) = self.waiting.remove(&id) {
                self.forward(id, waiting.inbound, waiting.tried);
            }
        }
    }
}

impl NetworkBehaviour for RpcForward {
    type ConnectionHandler = ForwardHandler;
    type ToSwarm = RpcPair;

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(self.handler_for(&peer))
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        peer: PeerId,
        _: &Multiaddr,
        _: Endpoint,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(self.handler_for(&peer))
    }

    fn on_swarm_event(&mut self, event: FromSwarm<Self::ConnectionHandler>) {
        match event {
            FromSwarm::ConnectionEstablished(ConnectionEstablished {
                peer_id,
                connection_id,
                ..
            }) if !self.private.contains(&peer_id) => {
                self.upstreams.push((peer_id, connection_id));
                self.count_full_nodes();
            }
            FromSwarm::ConnectionClosed(ConnectionClosed {
                peer_id,
                connection_id,
                ..
            }) => self.connection_closed(peer_id, connection_id),
            _ => {}
        }
    }

    fn on_connection_handler_event(
        &mut self,
        peer: PeerId,
        _: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {
            HandlerEvent::Inbound(inbound) => {
                let id = self.next_id;
                self.next_id += 1;
                self.forward(id, inbound, Vec::new());
            }
            HandlerEvent::Upstream(id, to_upstream) => {
                self.metrics
                    .upstream_attempts
                    .get_or_create(&UpstreamAttempt::Opened)
                    .inc();
                // Gone if the private peer's stream was dropped meanwhile: then this one
                // is dropped too, which closes it.
                if let Some(waiting) = self.waiting.remove(&id) {
                    if self.preferred != Some(peer) {
                        log::info!("forwarding private peers' RPC streams to full node {peer}");
                    }
                    self.metrics
                        .streams
                        .get_or_create(&StreamOutcome::Forwarded)
                        .inc();
                    self.preferred = Some(peer);
                    self.actions.push_back(ToSwarm::GenerateEvent(RpcPair {
                        from_private: waiting.inbound,
                        to_upstream,
                        upstream: peer,
                    }));
                }
            }
            HandlerEvent::UpstreamFailed(id) => {
                self.metrics
                    .upstream_attempts
                    .get_or_create(&UpstreamAttempt::Refused)
                    .inc();
                if self.preferred == Some(peer) {
                    self.preferred = None;
                }
                if let Some(waiting) = self.waiting.remove(&id) {
                    log::debug!("{peer} refused a forwarded RPC stream; asking another node");
                    self.forward(id, waiting.inbound, waiting.tried);
                }
            }
        }
    }

    fn poll(
        &mut self,
        _: &mut Context<'_>,
        _: &mut impl PollParameters,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        match self.actions.pop_front() {
            Some(action) => Poll::Ready(action),
            None => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn forward_with(upstreams: &[PeerId], preferred: Option<PeerId>) -> RpcForward {
        let mut forward = RpcForward::new(&PrivatePeers::default(), RpcMetrics::default());
        forward.upstreams = upstreams
            .iter()
            .enumerate()
            .map(|(n, &peer)| (peer, ConnectionId::new_unchecked(n)))
            .collect();
        forward.preferred = preferred;
        forward
    }

    fn peers() -> [PeerId; 3] {
        [PeerId::random(), PeerId::random(), PeerId::random()]
    }

    #[test]
    fn asks_the_full_node_that_took_the_last_stream() {
        let [old, newer, newest] = peers();
        let forward = forward_with(&[old, newer, newest], Some(newest));
        assert_eq!(forward.next_upstream(&[]).map(|(p, _)| p), Some(newest));
    }

    #[test]
    fn without_one_asks_the_oldest_connection() {
        let [old, newer, _] = peers();
        let forward = forward_with(&[old, newer], None);
        assert_eq!(forward.next_upstream(&[]).map(|(p, _)| p), Some(old));
    }

    #[test]
    fn never_asks_a_full_node_twice_for_one_stream() {
        let [old, newer, newest] = peers();
        let forward = forward_with(&[old, newer, newest], Some(newest));
        assert_eq!(
            forward.next_upstream(&[newest, old]).map(|(p, _)| p),
            Some(newer)
        );
        assert_eq!(forward.next_upstream(&[newest, old, newer]), None);
    }

    #[test]
    fn stops_preferring_a_full_node_that_refuses_a_stream() {
        let [old, newer, _] = peers();
        let mut forward = forward_with(&[old, newer], Some(newer));
        let refused = HandlerEvent::UpstreamFailed(0);
        forward.on_connection_handler_event(newer, ConnectionId::new_unchecked(1), refused);
        assert_eq!(forward.preferred, None);
    }

    #[test]
    fn forgets_a_full_node_once_its_last_connection_closes() {
        let [old, newer, _] = peers();
        let mut forward = forward_with(&[old, newer, newer], Some(newer));
        forward.connection_closed(newer, ConnectionId::new_unchecked(1));
        assert_eq!(forward.preferred, Some(newer), "it has another connection");
        forward.connection_closed(newer, ConnectionId::new_unchecked(2));
        assert_eq!(forward.preferred, None);
        assert_eq!(forward.next_upstream(&[]).map(|(p, _)| p), Some(old));
    }

    #[test]
    fn counts_the_full_nodes_once_each() {
        let [old, newer, _] = peers();
        let mut forward = forward_with(&[old, newer, newer], None);
        forward.count_full_nodes();
        assert_eq!(forward.metrics.full_nodes.get(), 2);
        forward.connection_closed(newer, ConnectionId::new_unchecked(1));
        assert_eq!(
            forward.metrics.full_nodes.get(),
            2,
            "it has another connection"
        );
        forward.connection_closed(newer, ConnectionId::new_unchecked(2));
        assert_eq!(forward.metrics.full_nodes.get(), 1);
    }

    #[test]
    fn counts_a_refusal() {
        let [old, _, _] = peers();
        let mut forward = forward_with(&[old], None);
        let refused = HandlerEvent::UpstreamFailed(0);
        forward.on_connection_handler_event(old, ConnectionId::new_unchecked(0), refused);
        let refusals = forward
            .metrics
            .upstream_attempts
            .get_or_create(&UpstreamAttempt::Refused)
            .get();
        assert_eq!(refusals, 1);
    }
}
