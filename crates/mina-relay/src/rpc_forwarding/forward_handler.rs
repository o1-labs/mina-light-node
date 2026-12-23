use std::collections::VecDeque;
use std::sync::Arc;
use std::task::{Context, Poll};

use either::Either;
use libp2p::core::upgrade::{DeniedUpgrade, ReadyUpgrade};
use libp2p::futures::future;
use libp2p::swarm::handler::{
    ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
};
use libp2p::swarm::{
    ConnectionHandler, ConnectionHandlerEvent, KeepAlive, Stream, StreamProtocol, SubstreamProtocol,
};
use void::Void;

use super::{HandlerEvent, HeldStream, OpenUpstream, RPC_PROTOCOL};

/// One connection's part in forwarding. It takes the RPC streams the peer opens, if the
/// peer is private, and opens RPC streams to the peer when asked.
pub(crate) struct ForwardHandler {
    /// Whether the peer may open RPC streams here: only a private peer may.
    accept_inbound: bool,
    to_open: VecDeque<u64>,
    events: VecDeque<HandlerEvent>,
    /// Shared with every stream handed up. The swarm closes a connection once all its
    /// handlers are idle, whatever streams are open on it, so this one is not idle while
    /// a stream it handed up is still being forwarded.
    held: Arc<()>,
}

impl ForwardHandler {
    pub(crate) fn new(accept_inbound: bool) -> Self {
        Self {
            accept_inbound,
            to_open: VecDeque::new(),
            events: VecDeque::new(),
            held: Arc::new(()),
        }
    }

    fn hold(&self, stream: Stream) -> HeldStream {
        HeldStream {
            stream,
            hold: Arc::clone(&self.held),
        }
    }
}

impl ConnectionHandler for ForwardHandler {
    type FromBehaviour = OpenUpstream;
    type ToBehaviour = HandlerEvent;
    type Error = Void;
    type InboundProtocol = Either<ReadyUpgrade<StreamProtocol>, DeniedUpgrade>;
    type OutboundProtocol = ReadyUpgrade<StreamProtocol>;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = u64;

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol, ()> {
        let upgrade = if self.accept_inbound {
            Either::Left(ReadyUpgrade::new(RPC_PROTOCOL))
        } else {
            Either::Right(DeniedUpgrade)
        };
        SubstreamProtocol::new(upgrade, ())
    }

    /// A private peer's connection is never idle. Gossip does not keep it open: an explicit
    /// peer is not in the mesh, and gossipsub counts only connections to the mesh as in use.
    fn connection_keep_alive(&self) -> KeepAlive {
        if self.accept_inbound || Arc::strong_count(&self.held) > 1 || !self.to_open.is_empty() {
            KeepAlive::Yes
        } else {
            KeepAlive::No
        }
    }

    fn on_behaviour_event(&mut self, OpenUpstream(id): OpenUpstream) {
        self.to_open.push_back(id);
    }

    fn poll(
        &mut self,
        _cx: &mut Context<'_>,
    ) -> Poll<ConnectionHandlerEvent<Self::OutboundProtocol, u64, HandlerEvent, Void>> {
        if let Some(id) = self.to_open.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(ReadyUpgrade::new(RPC_PROTOCOL), id),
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
                protocol, ..
            }) => match protocol {
                future::Either::Left(stream) => HandlerEvent::Inbound(self.hold(stream)),
                future::Either::Right(never) => void::unreachable(never),
            },
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol: stream,
                info: id,
            }) => HandlerEvent::Upstream(id, self.hold(stream)),
            ConnectionEvent::DialUpgradeError(DialUpgradeError { info: id, .. }) => {
                HandlerEvent::UpstreamFailed(id)
            }
            _ => return,
        };
        self.events.push_back(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn never_idle_with_a_private_peer() {
        assert!(ForwardHandler::new(true).connection_keep_alive().is_yes());
    }

    #[test]
    fn idle_until_asked_to_open_a_stream() {
        let mut handler = ForwardHandler::new(false);
        assert!(!handler.connection_keep_alive().is_yes());
        handler.on_behaviour_event(OpenUpstream(0));
        assert!(handler.connection_keep_alive().is_yes());
    }

    #[test]
    fn keeps_the_connection_while_a_stream_it_handed_up_lives() {
        let handler = ForwardHandler::new(false);
        let share = Arc::clone(&handler.held);
        assert!(handler.connection_keep_alive().is_yes());
        drop(share);
        assert!(!handler.connection_keep_alive().is_yes());
    }
}
