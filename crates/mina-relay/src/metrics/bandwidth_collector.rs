use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use libp2p::bandwidth::BandwidthSinks;
use prometheus_client::collector::Collector;
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::registry::{Descriptor, LocalMetric};
use prometheus_client::MaybeOwned;

/// The bytes read and written on the swarm's streams, as libp2p's bandwidth logging counts
/// them: what the protocols send, without the transport's encryption and framing.
pub(crate) struct BandwidthCollector(Arc<BandwidthSinks>);

impl BandwidthCollector {
    pub(crate) fn new(sinks: Arc<BandwidthSinks>) -> Self {
        Self(sinks)
    }
}

impl fmt::Debug for BandwidthCollector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BandwidthCollector").finish_non_exhaustive()
    }
}

impl Collector for BandwidthCollector {
    fn collect<'a>(
        &'a self,
    ) -> Box<dyn Iterator<Item = (Cow<'a, Descriptor>, MaybeOwned<'a, Box<dyn LocalMetric>>)> + 'a>
    {
        let samples = [
            (
                "libp2p_bandwidth_inbound_bytes",
                "bytes read on the node's p2p streams",
                self.0.total_inbound(),
            ),
            (
                "libp2p_bandwidth_outbound_bytes",
                "bytes written on the node's p2p streams",
                self.0.total_outbound(),
            ),
        ];
        Box::new(samples.into_iter().map(|(name, help, bytes)| {
            let descriptor = Descriptor::new(name, help, None, None, vec![]);
            let counter: Box<dyn LocalMetric> = Box::new(ConstCounter::new(bytes));
            (Cow::Owned(descriptor), MaybeOwned::Owned(counter))
        }))
    }
}
