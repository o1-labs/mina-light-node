use std::path::PathBuf;

use mina_relay::{key_file, PrivatePeer, PrivatePeers, RelayOptions};

use super::{RelayConfigError, P2P_KEY_VAR, PRIVATE_PEERS_VAR};
use crate::trust::config::{process_env, var};

/// The relay settings: [`P2P_KEY_VAR`] and [`PRIVATE_PEERS_VAR`]. With neither set the node
/// gets a new peer ID on every start and has no private peers, as before.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RelayConfig {
    /// Where the node's libp2p key lives.
    pub key_file: Option<PathBuf>,
    /// Peers the node relays for and never names.
    pub private_peers: PrivatePeers,
}

impl RelayConfig {
    pub fn from_env() -> Result<Self, RelayConfigError> {
        Self::from_lookup(process_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, RelayConfigError> {
        let private_peers = var(&lookup, PRIVATE_PEERS_VAR)
            .map(|list| parse_private_peers(&list))
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            key_file: var(&lookup, P2P_KEY_VAR).map(PathBuf::from),
            private_peers,
        })
    }

    /// What the gossip layer takes, with the key read from [`RelayConfig::key_file`], or
    /// written there on first start.
    pub fn into_options(self) -> Result<RelayOptions, RelayConfigError> {
        let key = self
            .key_file
            .as_deref()
            .map(key_file::load_or_create)
            .transpose()
            .map_err(|source| RelayConfigError::Key {
                var: P2P_KEY_VAR,
                source,
            })?;
        Ok(RelayOptions {
            key,
            private_peers: self.private_peers,
            ..Default::default()
        })
    }
}

/// A comma-separated list of peer IDs or multiaddresses. Blank entries are skipped.
fn parse_private_peers(list: &str) -> Result<PrivatePeers, RelayConfigError> {
    list.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(str::parse::<PrivatePeer>)
        .collect::<Result<Vec<_>, _>>()
        .map(PrivatePeers::new)
        .map_err(|source| RelayConfigError::PrivatePeer {
            var: PRIVATE_PEERS_VAR,
            source,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRODUCER: &str = "12D3KooWAjZGMxoTkVn4bWM1hh9wSeaDG1o9w7ET4q4frWncH4UR";
    const OTHER: &str = "12D3KooWLyLeEsqgdFwpHAGsm1uRHBoJYYANUEefn94b8MfRip7q";

    fn config(vars: &[(&str, &str)]) -> Result<RelayConfig, RelayConfigError> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        RelayConfig::from_lookup(move |name| {
            vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
        })
    }

    #[test]
    fn nothing_set_is_the_old_behaviour() {
        assert_eq!(config(&[]).unwrap(), RelayConfig::default());
        let options = config(&[]).unwrap().into_options().unwrap();
        assert!(options.key.is_none() && options.private_peers.is_empty());
    }

    #[test]
    fn reads_the_key_file_and_the_private_peers() {
        let addr = format!("/ip4/172.30.0.20/tcp/8302/p2p/{PRODUCER}");
        let read = config(&[
            (P2P_KEY_VAR, " /var/lib/light-node/p2p.key "),
            (PRIVATE_PEERS_VAR, &format!(" {addr} ,, {OTHER} ")),
        ])
        .unwrap();
        assert_eq!(
            read.key_file,
            Some(PathBuf::from("/var/lib/light-node/p2p.key"))
        );
        let peers: Vec<_> = read.private_peers.iter().collect();
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0].addr, Some(addr.parse().unwrap()));
        assert_eq!(peers[1].id.to_string(), OTHER);
        assert_eq!(peers[1].addr, None);
    }

    #[test]
    fn a_bad_private_peer_names_the_variable() {
        let error = config(&[(PRIVATE_PEERS_VAR, "/ip4/172.30.0.20/tcp/8302")]).unwrap_err();
        assert!(error.to_string().starts_with(PRIVATE_PEERS_VAR), "{error}");
    }

    #[test]
    fn the_key_file_gives_the_same_peer_id_every_start() {
        let dir = std::env::temp_dir().join(format!("relay-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key_file = dir.join("p2p.key");
        let _ = std::fs::remove_file(&key_file);
        let start = || {
            config(&[(P2P_KEY_VAR, key_file.to_str().unwrap())])
                .unwrap()
                .into_options()
                .unwrap()
                .key
                .unwrap()
                .public()
                .to_peer_id()
        };
        assert_eq!(start(), start());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_unreadable_key_file_names_the_variable() {
        let error = config(&[(P2P_KEY_VAR, "/no/such/dir/p2p.key")])
            .unwrap()
            .into_options()
            .unwrap_err();
        assert!(error.to_string().starts_with(P2P_KEY_VAR), "{error}");
    }
}
