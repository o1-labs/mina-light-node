use std::fmt;

use mina_p2p_messages::v2::StateHash;
use serde::Serialize;

use super::{SourceVerdict, Verdict};
use crate::metric::Metric;
use crate::trust::BlockId;

/// The result of comparing one block of the node's chain with every source.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CrossCheckReport {
    /// The block compared: on the node's chain, a few blocks below its tip.
    pub block: BlockId,
    pub sources: Vec<SourceVerdict>,
    /// Unix seconds when the check ran.
    pub checked_unix: u64,
}

impl CrossCheckReport {
    pub fn agreeing(&self) -> usize {
        self.count(|v| matches!(v, Verdict::Agrees))
    }

    pub fn disagreeing(&self) -> usize {
        self.count(|v| matches!(v, Verdict::Disagrees { .. }))
    }

    pub fn unavailable(&self) -> usize {
        self.count(|v| matches!(v, Verdict::Unavailable { .. }))
    }

    /// Whether the sources contradict the node: some source disagrees and no more sources
    /// agree than disagree. One odd source among several that agree is reported, but does
    /// not count as a conflict.
    pub fn is_conflict(&self) -> bool {
        let disagreeing = self.disagreeing();
        disagreeing > 0 && disagreeing >= self.agreeing()
    }

    /// Whether the sources back the node: some source agrees and none disagrees.
    pub fn is_confirmed(&self) -> bool {
        self.agreeing() > 0 && self.disagreeing() == 0
    }

    /// The sources that disagree, with the block each has instead.
    pub fn disagreements(&self) -> impl Iterator<Item = (&str, &StateHash)> {
        self.sources
            .iter()
            .filter_map(|source| match &source.verdict {
                Verdict::Disagrees { theirs } => Some((source.url.as_str(), theirs)),
                _ => None,
            })
    }

    pub fn metrics(&self) -> Vec<Metric> {
        vec![
            Metric::gauge(
                "mina_light_node_cross_check_agreeing",
                "latest cross-check: sources with the same block",
                self.agreeing() as u64,
            ),
            Metric::gauge(
                "mina_light_node_cross_check_disagreeing",
                "latest cross-check: sources with another block",
                self.disagreeing() as u64,
            ),
            Metric::gauge(
                "mina_light_node_cross_check_unavailable",
                "latest cross-check: sources that did not answer",
                self.unavailable() as u64,
            ),
            Metric::gauge(
                "mina_light_node_cross_check_conflict",
                "1 when other nodes contradict this chain",
                self.is_conflict().into(),
            ),
        ]
    }

    fn count(&self, matches: impl Fn(&Verdict) -> bool) -> usize {
        self.sources.iter().filter(|s| matches(&s.verdict)).count()
    }
}

impl fmt::Display for CrossCheckReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "h{} {}: {} agree, {} disagree, {} unavailable",
            self.block.height,
            self.block.state_hash,
            self.agreeing(),
            self.disagreeing(),
            self.unavailable()
        )
    }
}
