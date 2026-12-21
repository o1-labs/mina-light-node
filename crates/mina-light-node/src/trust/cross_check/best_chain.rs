//! The answer to a `bestChain` GraphQL query, as much of it as the cross-check reads.

use mina_p2p_messages::v2::StateHash;
use serde::Deserialize;

/// `{ "data": { "bestChain": [ … ] } }`; `data` is missing when the query failed.
#[derive(Deserialize)]
pub(super) struct BestChainAnswer {
    data: Option<BestChainData>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BestChainData {
    best_chain: Vec<ChainBlock>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChainBlock {
    state_hash: String,
    protocol_state: ProtocolState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProtocolState {
    consensus_state: ConsensusState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConsensusState {
    /// GraphQL sends heights as strings.
    block_height: String,
}

impl BestChainAnswer {
    /// The query that this is the answer to, for the `count` most recent blocks.
    pub fn query(count: u32) -> String {
        format!(
            "{{ bestChain(maxLength: {count}) {{ stateHash protocolState {{ consensusState {{ blockHeight }} }} }} }}"
        )
    }

    /// The block at `height`; `Ok(None)` when the answer does not reach it.
    pub fn block_at(self, height: u32) -> Result<Option<StateHash>, String> {
        let data = self.data.ok_or("the answer has no data")?;
        let height = height.to_string();
        let Some(block) = data
            .best_chain
            .into_iter()
            .find(|block| block.protocol_state.consensus_state.block_height == height)
        else {
            return Ok(None);
        };
        block
            .state_hash
            .parse()
            .map(Some)
            .map_err(|_| format!("{:?} is not a state hash", block.state_hash))
    }
}
