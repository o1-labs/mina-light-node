/// Asks a connection's handler to open an RPC stream to its peer, for the waiting stream
/// with this id.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OpenUpstream(pub(crate) u64);
