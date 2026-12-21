/// A private peer was not given as a peer ID or a multiaddress with one.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PrivatePeerError {
    /// Neither a peer ID nor a multiaddress.
    #[error("{0:?} is not a peer ID or a multiaddress")]
    NotAPeer(String),
    /// A multiaddress, but with no `/p2p/<peer ID>` part to know the peer by.
    #[error("{0:?} has no /p2p/<peer ID> part")]
    NoPeerId(String),
}
