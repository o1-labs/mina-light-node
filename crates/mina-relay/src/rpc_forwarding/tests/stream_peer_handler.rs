use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use either::Either;
use libp2p::core::upgrade::{DeniedUpgrade, ReadyUpgrade};
use libp2p::futures::future;
use libp2p::swarm::handler::{
    ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
};
use libp2p::swarm::{
    ConnectionHandler, ConnectionHandlerEvent, KeepAlive, StreamProtocol, SubstreamProtocol,
};
use void::Void;

use super::PeerEvent;

const RPC: StreamProtocol = StreamProtocol::new("coda/rpcs/0.0.1");

/// A test peer's connection: opens RPC streams when asked, and takes them while `accept`
/// is set, read for each new stream.
pub(super) struct StreamPeerHandler {
    pub(super) accept: Arc<AtomicBool>,
    pub(super) to_open: VecDeque<u64>,
    pub(super) events: VecDeque<PeerEvent>,
}

impl ConnectionHandler for StreamPeerHandler {
    type FromBehaviour = u64;
    type ToBehaviour = PeerEvent;
    type Error = Void;
    type InboundProtocol = Either<ReadyUpgrade<StreamProtocol>, DeniedUpgrade>;
    type OutboundProtocol = ReadyUpgrade<StreamProtocol>;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = u64;

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol, ()> {
        let upgrade = match self.accept.load(Ordering::SeqCst) {
            true => Either::Left(ReadyUpgrade::new(RPC)),
            false => Either::Right(DeniedUpgrade),
        };
        SubstreamProtocol::new(upgrade, ())
    }

    fn connection_keep_alive(&self) -> KeepAlive {
        KeepAlive::Yes
    }

    fn on_behaviour_event(&mut self, id: u64) {
        self.to_open.push_back(id);
    }

    fn poll(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<ConnectionHandlerEvent<Self::OutboundProtocol, u64, PeerEvent, Void>> {
        if let Some(id) = self.to_open.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(ReadyUpgrade::new(RPC), id),
            });
        }
        match self.events.pop_front() {
            Some(event) => Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(event)),
            None => Poll::Pending,
        }
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<Self::InboundProtocol, Self::OutboundProtocol, (), u64>,
    ) {
        let event = match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol: future::Either::Left(stream),
                ..
            }) => PeerEvent::Accepted(stream),
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol: stream,
                info: id,
            }) => PeerEvent::Opened(id, stream),
            ConnectionEvent::DialUpgradeError(DialUpgradeError { info: id, .. }) => {
                PeerEvent::Refused(id)
            }
            _ => return,
        };
        self.events.push_back(event);
    }
}
