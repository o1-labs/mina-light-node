use libp2p::Stream;

/// What a [`super::StreamPeerHandler`] reports.
#[derive(Debug)]
pub(super) enum PeerEvent {
    Accepted(Stream),
    Opened(u64, Stream),
    Refused(u64),
}
