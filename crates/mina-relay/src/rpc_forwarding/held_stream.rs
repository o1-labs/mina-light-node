use std::sync::Arc;

use libp2p::Stream;

/// A stream handed up by a [`super::ForwardHandler`], with a share of the handler's hold:
/// while any share is alive, the handler keeps its connection open.
#[derive(Debug)]
pub(crate) struct HeldStream {
    pub(crate) stream: Stream,
    pub(crate) hold: Arc<()>,
}
