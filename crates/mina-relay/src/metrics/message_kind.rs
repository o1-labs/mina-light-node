use prometheus_client::encoding::{EncodeLabel, EncodeLabelSet, LabelSetEncoder};

/// What a gossip message carries, from its tag (byte 8 of the payload).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum MessageKind {
    Block,
    SnarkPool,
    TransactionPool,
    Other,
}

impl MessageKind {
    pub(crate) fn of(data: &[u8]) -> Self {
        match data.get(8) {
            Some(0) => Self::Block,
            Some(1) => Self::SnarkPool,
            Some(2) => Self::TransactionPool,
            _ => Self::Other,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::SnarkPool => "snark_pool",
            Self::TransactionPool => "transaction_pool",
            Self::Other => "other",
        }
    }
}

impl EncodeLabelSet for MessageKind {
    fn encode(&self, mut encoder: LabelSetEncoder) -> Result<(), std::fmt::Error> {
        ("kind", self.as_str()).encode(encoder.encode_label())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_tag() {
        let tagged = |tag| [[0; 8].as_slice(), &[tag]].concat();
        assert_eq!(MessageKind::of(&tagged(0)), MessageKind::Block);
        assert_eq!(MessageKind::of(&tagged(1)), MessageKind::SnarkPool);
        assert_eq!(MessageKind::of(&tagged(2)), MessageKind::TransactionPool);
        assert_eq!(MessageKind::of(&tagged(7)), MessageKind::Other);
        assert_eq!(MessageKind::of(&[0; 4]), MessageKind::Other);
    }
}
