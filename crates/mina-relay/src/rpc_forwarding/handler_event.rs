use super::HeldStream;

/// What a connection's [`super::ForwardHandler`] reports.
#[derive(Debug)]
pub(crate) enum HandlerEvent {
    /// The peer, a private one, opened an RPC stream.
    Inbound(HeldStream),
    /// The RPC stream asked for with this id is open.
    Upstream(u64, HeldStream),
    /// The RPC stream asked for with this id could not be opened.
    UpstreamFailed(u64),
}
