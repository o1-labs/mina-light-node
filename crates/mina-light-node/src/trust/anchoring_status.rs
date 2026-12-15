use serde::Serialize;

use super::{AnchorSource, BlockId};
use crate::metric::Metric;

/// What `/status` and `/metrics` show about anchoring.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct AnchoringStatus {
    /// The block tips must link to by hash; `None` until the first one is picked.
    pub anchor: Option<BlockId>,
    pub source: Option<AnchorSource>,
    /// Verified blocks not adopted because they did not link to the anchor.
    pub refused: u64,
    /// Why the last of them was refused.
    pub last_refusal: Option<String>,
}

impl AnchoringStatus {
    pub fn metrics(&self) -> Vec<Metric> {
        let refused = Metric::counter(
            "mina_light_node_unanchored_total",
            "verified blocks not adopted because they did not link to the anchor",
            self.refused,
        );
        let anchor = self.anchor.as_ref().map(|anchor| {
            Metric::gauge(
                "mina_light_node_anchor_height",
                "height of the block tips must link to",
                anchor.height.into(),
            )
        });
        [Some(refused), anchor].into_iter().flatten().collect()
    }
}
