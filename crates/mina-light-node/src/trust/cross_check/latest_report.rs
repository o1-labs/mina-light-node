use std::sync::{PoisonError, RwLock, RwLockReadGuard};

use super::CrossCheckReport;

/// The latest cross-check report, shared between the cross-check task and the HTTP
/// handlers.
#[derive(Debug, Default)]
pub struct LatestReport(RwLock<Option<CrossCheckReport>>);

impl LatestReport {
    pub fn publish(&self, report: CrossCheckReport) {
        // Replacing the value whole cannot leave it half-written, so a poisoned lock is
        // recovered rather than failing every later caller.
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Some(report);
    }

    /// The latest report; `None` before the first check.
    pub fn get(&self) -> Option<CrossCheckReport> {
        self.read().clone()
    }

    /// Whether the latest report says other nodes contradict this chain.
    pub fn is_conflict(&self) -> bool {
        self.read()
            .as_ref()
            .is_some_and(CrossCheckReport::is_conflict)
    }

    fn read(&self) -> RwLockReadGuard<'_, Option<CrossCheckReport>> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }
}
