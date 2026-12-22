use prometheus_client::encoding::{EncodeLabel, EncodeLabelSet, LabelSetEncoder};

/// How a full node answered when asked to take a forwarded RPC stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum UpstreamAttempt {
    Opened,
    Refused,
}

impl EncodeLabelSet for UpstreamAttempt {
    fn encode(&self, mut encoder: LabelSetEncoder) -> Result<(), std::fmt::Error> {
        let result = match self {
            Self::Opened => "opened",
            Self::Refused => "refused",
        };
        ("result", result).encode(encoder.encode_label())
    }
}
