//! The environment variables the trust checks read, in one place.

mod anchor_config;
mod config_error;

pub use anchor_config::AnchorConfig;
pub use config_error::ConfigError;

/// A block the operator trusts, written `height:state_hash`. Tips must link to it by hash.
pub const CHECKPOINT_VAR: &str = "LIGHT_NODE_CHECKPOINT";

/// A file where the node saves its moving anchor, and reads it back on restart.
pub const ANCHOR_FILE_VAR: &str = "LIGHT_NODE_ANCHOR_FILE";

/// The value of an environment variable, trimmed. Unset and blank are both `None`.
fn var(lookup: &impl Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    lookup(name)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Reads the process environment.
fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}
