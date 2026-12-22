use std::fmt;

/// How logs and metrics name a private peer: by its place in the list the node was given,
/// `private-peer-1` for the first, never by its peer ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PrivatePeerAlias(usize);

impl PrivatePeerAlias {
    /// The alias of the peer at `index` (from 0) in the list.
    pub(crate) fn at(index: usize) -> Self {
        Self(index + 1)
    }
}

impl fmt::Display for PrivatePeerAlias {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "private-peer-{}", self.0)
    }
}
