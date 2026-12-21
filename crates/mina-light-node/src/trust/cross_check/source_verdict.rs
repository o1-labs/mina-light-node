use serde::Serialize;

use super::Verdict;

/// One source's verdict.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SourceVerdict {
    pub url: String,
    #[serde(flatten)]
    pub verdict: Verdict,
}
