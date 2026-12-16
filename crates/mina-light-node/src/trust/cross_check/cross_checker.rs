use super::{cross_check, CrossCheckReport};
use crate::trust::config::CrossCheckConfig;
use crate::trust::BlockId;

/// Compares the node's chain with other nodes on a schedule.
pub struct CrossChecker {
    client: reqwest::Client,
    config: CrossCheckConfig,
}

impl CrossChecker {
    pub fn new(config: CrossCheckConfig) -> Self {
        Self {
            client: reqwest::Client::new(),
            config,
        }
    }

    /// Every `config.every`, compare the block `block_to_compare` names with every source,
    /// log the result and hand the report to `publish`. While there is no block to compare
    /// (no anchored tip yet), the round is skipped. Runs until the task is dropped.
    pub async fn run(
        self,
        block_to_compare: impl Fn() -> Option<BlockId>,
        publish: impl Fn(CrossCheckReport),
    ) {
        log::info!(
            "cross-checking against {} source(s) every {}s",
            self.config.sources.len(),
            self.config.every.as_secs()
        );
        let mut rounds = tokio::time::interval(self.config.every);
        loop {
            rounds.tick().await;
            let Some(block) = block_to_compare() else {
                continue;
            };
            let report = cross_check(&self.client, &self.config.sources, block).await;
            log_report(&report);
            publish(report);
        }
    }
}

fn log_report(report: &CrossCheckReport) {
    if report.is_conflict() {
        log::error!("cross-check {report}: the sources contradict this node's chain");
    } else if report.is_confirmed() {
        log::info!("cross-check {report}");
    } else {
        log::warn!("cross-check {report}");
    }
    for (url, theirs) in report.disagreements() {
        log::warn!("  {url} has {theirs} at h{}", report.block.height);
    }
}
