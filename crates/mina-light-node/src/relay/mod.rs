//! The environment variables that make the node a relay for a hidden block producer: a
//! block producer that reaches the network only through this node, which never names it.

mod relay_config;
mod relay_config_error;

pub use relay_config::RelayConfig;
pub use relay_config_error::RelayConfigError;

/// A file holding the node's libp2p key, created on first start. With it the peer ID stays
/// the same across restarts, so a block producer can name this node as its peer.
pub const P2P_KEY_VAR: &str = "LIGHT_NODE_P2P_KEY";

/// Comma-separated peers this node relays for and never names: peer IDs, or multiaddresses
/// ending in `/p2p/<peer ID>` for peers the node should dial.
pub const PRIVATE_PEERS_VAR: &str = "LIGHT_NODE_PRIVATE_PEERS";
