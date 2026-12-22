//! Forwarding for a private peer's RPCs. A block producer behind this node asks it for
//! blocks and ledgers when it bootstraps or catches up. This node holds neither, so it
//! passes each RPC stream on to a full node it is connected to, and copies the bytes both
//! ways without reading them. The producer checks every answer itself, and the full node
//! sees this node, not the producer.
//!
//! Only private peers can open RPC streams here. To every other peer the RPC protocol stays
//! unsupported, as before, so the node is no RPC proxy for the network.

mod counted;
mod forward_handler;
mod handler_event;
mod held_stream;
mod open_upstream;
mod pipe;
mod repolled;
mod rpc_forward;
mod rpc_pair;
mod waiting_stream;

#[cfg(test)]
mod tests;

use libp2p::StreamProtocol;

pub(crate) use pipe::pipe;
pub(crate) use rpc_forward::RpcForward;
pub(crate) use rpc_pair::RpcPair;

use counted::Counted;
use forward_handler::ForwardHandler;
use handler_event::HandlerEvent;
use held_stream::HeldStream;
use open_upstream::OpenUpstream;
use repolled::repolled;
use waiting_stream::WaitingStream;

/// Mina's RPC protocol: one stream per call, async-rpc framing inside.
const RPC_PROTOCOL: StreamProtocol = StreamProtocol::new("coda/rpcs/0.0.1");
