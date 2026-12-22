use prometheus_client::encoding::{EncodeLabel, EncodeLabelSet, LabelSetEncoder};

/// Which way bytes crossed a forwarded RPC stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum StreamDirection {
    /// From the full node, to the private peer: the answers.
    ToPrivatePeer,
    /// From the private peer, to the full node: the queries.
    ToFullNode,
}

impl EncodeLabelSet for StreamDirection {
    fn encode(&self, mut encoder: LabelSetEncoder) -> Result<(), std::fmt::Error> {
        let direction = match self {
            Self::ToPrivatePeer => "to_private_peer",
            Self::ToFullNode => "to_full_node",
        };
        ("direction", direction).encode(encoder.encode_label())
    }
}
