use prometheus_client::encoding::{EncodeLabel, EncodeLabelSet, LabelSetEncoder};

/// What became of an RPC stream a private peer opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum StreamOutcome {
    /// A full node took it.
    Forwarded,
    /// No full node took it: none was connected, or each one asked refused.
    Dropped,
}

impl EncodeLabelSet for StreamOutcome {
    fn encode(&self, mut encoder: LabelSetEncoder) -> Result<(), std::fmt::Error> {
        let outcome = match self {
            Self::Forwarded => "forwarded",
            Self::Dropped => "dropped",
        };
        ("outcome", outcome).encode(encoder.encode_label())
    }
}
