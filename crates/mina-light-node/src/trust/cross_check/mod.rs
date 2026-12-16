//! Compare a block of the node's chain with what other nodes report.
//!
//! A source is a Mina daemon's GraphQL endpoint. The node picks a block on its anchored
//! chain [`CONFIRMATIONS`] below the tip, where honest nodes have stopped switching between
//! forks, and asks each source for its block at that height.
//!
//! Sources are not trusted: a source that disagrees may be the one that is wrong. The
//! report says who agrees and who does not, and [`CrossCheckReport::is_conflict`] says
//! when the node should stop presenting its chain as settled.

mod best_chain;
mod cross_checker;
mod latest_report;
mod report;
mod source_verdict;
mod verdict;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mina_p2p_messages::v2::StateHash;

use crate::trust::BlockId;
use best_chain::BestChainAnswer;
pub use cross_checker::CrossChecker;
pub use latest_report::LatestReport;
pub use report::CrossCheckReport;
pub use source_verdict::SourceVerdict;
pub use verdict::Verdict;

/// How far below the tip the compared block is.
pub const CONFIRMATIONS: u32 = 10;

/// How many of a source's most recent blocks are fetched.
const RECENT_BLOCKS: u32 = 50;

const QUERY_TIMEOUT: Duration = Duration::from_secs(20);

/// Compare `ours` with every source, querying them at the same time.
pub async fn cross_check(
    client: &reqwest::Client,
    sources: &[String],
    ours: BlockId,
) -> CrossCheckReport {
    let checked_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let mut queries = tokio::task::JoinSet::new();
    for (i, url) in sources.iter().enumerate() {
        let (client, url, height) = (client.clone(), url.clone(), ours.height);
        queries.spawn(async move { (i, block_at(&client, &url, height).await) });
    }

    let mut verdicts: Vec<Option<Verdict>> = vec![None; sources.len()];
    while let Some(joined) = queries.join_next().await {
        if let Ok((i, answer)) = joined {
            verdicts[i] = Some(verdict(&ours, answer));
        }
    }

    CrossCheckReport {
        sources: sources
            .iter()
            .zip(verdicts)
            .map(|(url, verdict)| SourceVerdict {
                url: url.clone(),
                verdict: verdict.unwrap_or(Verdict::Unavailable {
                    reason: "the query did not finish".into(),
                }),
            })
            .collect(),
        block: ours,
        checked_unix,
    }
}

fn verdict(ours: &BlockId, answer: Result<Option<StateHash>, String>) -> Verdict {
    match answer {
        Ok(Some(theirs)) if theirs == ours.state_hash => Verdict::Agrees,
        Ok(Some(theirs)) => Verdict::Disagrees { theirs },
        Ok(None) => Verdict::Unavailable {
            reason: format!("height {} is not in its recent chain", ours.height),
        },
        Err(reason) => Verdict::Unavailable { reason },
    }
}

/// The block a source has at `height`, from its most recent blocks.
async fn block_at(
    client: &reqwest::Client,
    url: &str,
    height: u32,
) -> Result<Option<StateHash>, String> {
    client
        .post(url)
        .timeout(QUERY_TIMEOUT)
        .json(&serde_json::json!({ "query": BestChainAnswer::query(RECENT_BLOCKS) }))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| e.to_string())?
        .json::<BestChainAnswer>()
        .await
        .map_err(|e| format!("not a bestChain answer: {e}"))?
        .block_at(height)
}

#[cfg(test)]
mod tests {
    use super::*;

    const OURS: &str = "3NLuKQmhHVKQ6s2LSjdEVHqb4uAbeUQuHxKt9v3XVnEqhUnEZdUL";
    const OTHER: &str = "3NL9W21B2zxmbEZD4poMf98D4pTNWuMgiKjPYMXMd9jAxk3FfDfZ";

    /// A real devnet node's answer, shortened to two blocks.
    const ANSWER: &str = r#"{"data":{"bestChain":[
        {"stateHash":"3NLuKQmhHVKQ6s2LSjdEVHqb4uAbeUQuHxKt9v3XVnEqhUnEZdUL","protocolState":{"consensusState":{"blockHeight":"604310"}}},
        {"stateHash":"3NL9W21B2zxmbEZD4poMf98D4pTNWuMgiKjPYMXMd9jAxk3FfDfZ","protocolState":{"consensusState":{"blockHeight":"604311"}}}]}}"#;

    fn ours() -> BlockId {
        format!("604310:{OURS}").parse().unwrap()
    }

    fn disagree() -> Verdict {
        Verdict::Disagrees {
            theirs: OTHER.parse().unwrap(),
        }
    }

    fn down() -> Verdict {
        Verdict::Unavailable {
            reason: "timed out".into(),
        }
    }

    fn report(verdicts: Vec<Verdict>) -> CrossCheckReport {
        CrossCheckReport {
            block: ours(),
            sources: verdicts
                .into_iter()
                .enumerate()
                .map(|(i, verdict)| SourceVerdict {
                    url: format!("https://source-{i}/graphql"),
                    verdict,
                })
                .collect(),
            checked_unix: 0,
        }
    }

    #[test]
    fn finds_the_block_at_a_height_in_a_bestchain_answer() {
        let answer = || serde_json::from_str::<BestChainAnswer>(ANSWER).unwrap();
        assert_eq!(answer().block_at(604310), Ok(Some(OURS.parse().unwrap())));
        assert_eq!(answer().block_at(604311), Ok(Some(OTHER.parse().unwrap())));
        assert_eq!(answer().block_at(604000), Ok(None));
    }

    #[test]
    fn a_graphql_error_has_no_data() {
        let answer: BestChainAnswer =
            serde_json::from_str(r#"{"errors":[{"message":"boom"}]}"#).unwrap();
        assert!(answer.block_at(604310).is_err());
    }

    #[test]
    fn compares_the_hash_at_the_height() {
        let ours = ours();
        assert_eq!(
            verdict(&ours, Ok(Some(OURS.parse().unwrap()))),
            Verdict::Agrees
        );
        assert_eq!(verdict(&ours, Ok(Some(OTHER.parse().unwrap()))), disagree());
        assert!(matches!(
            verdict(&ours, Ok(None)),
            Verdict::Unavailable { .. }
        ));
        assert!(matches!(
            verdict(&ours, Err("timed out".into())),
            Verdict::Unavailable { .. }
        ));
    }

    #[test]
    fn a_conflict_is_a_disagreement_not_outvoted() {
        let agree = || Verdict::Agrees;
        assert!(!report(vec![agree(), agree()]).is_conflict());
        assert!(
            !report(vec![down(), down()]).is_conflict(),
            "silence is not a conflict"
        );
        assert!(!report(vec![agree(), agree(), disagree()]).is_conflict());
        assert!(report(vec![agree(), disagree()]).is_conflict());
        assert!(report(vec![disagree(), down()]).is_conflict());

        assert!(report(vec![agree(), down()]).is_confirmed());
        assert!(!report(vec![agree(), agree(), disagree()]).is_confirmed());
        assert!(!report(vec![down()]).is_confirmed());
    }

    #[test]
    fn the_report_prints_its_counts_and_disagreements() {
        let r = report(vec![Verdict::Agrees, disagree(), down()]);
        assert_eq!(
            r.to_string(),
            format!("h604310 {OURS}: 1 agree, 1 disagree, 1 unavailable")
        );
        let disagreements: Vec<(&str, String)> = r
            .disagreements()
            .map(|(url, h)| (url, h.to_string()))
            .collect();
        assert_eq!(
            disagreements,
            [("https://source-1/graphql", OTHER.to_string())]
        );
        let conflict = r
            .metrics()
            .into_iter()
            .find(|m| m.name.ends_with("conflict"));
        assert_eq!(conflict.map(|m| m.value), Some(1));
    }

    #[test]
    fn the_report_serializes_for_the_status_endpoint() {
        let json = serde_json::to_value(report(vec![disagree()])).unwrap();
        assert_eq!(json["block"]["height"], 604310);
        assert_eq!(json["block"]["state_hash"], OURS);
        assert_eq!(json["sources"][0]["verdict"], "disagrees");
        assert_eq!(json["sources"][0]["theirs"], OTHER);
    }

    #[test]
    fn the_latest_report_answers_whether_there_is_a_conflict() {
        let latest = LatestReport::default();
        assert!(!latest.is_conflict());
        assert_eq!(latest.get(), None);
        latest.publish(report(vec![disagree()]));
        assert!(latest.is_conflict());
        assert_eq!(latest.get().map(|r| r.disagreeing()), Some(1));
    }
}
