use std::str::FromStr;

use libp2p::{Multiaddr, PeerId};

use crate::{peer_id_of, PrivatePeerError};

/// A peer the node relays for and never names to other peers, such as a block producer
/// that reaches the network only through this node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrivatePeer {
    pub id: PeerId,
    /// Where to dial the peer. Without one the node waits for the peer to dial in.
    pub addr: Option<Multiaddr>,
}

impl FromStr for PrivatePeer {
    type Err = PrivatePeerError;

    /// A peer ID (`12D3KooW…`), or a multiaddress with one (`/ip4/…/tcp/…/p2p/12D3KooW…`).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let not_a_peer = |_| PrivatePeerError::NotAPeer(s.to_string());
        if !s.starts_with('/') {
            let id = s.parse().map_err(not_a_peer)?;
            return Ok(Self { id, addr: None });
        }
        let addr: Multiaddr = s
            .parse()
            .map_err(|_| PrivatePeerError::NotAPeer(s.to_string()))?;
        let id = peer_id_of(&addr).ok_or_else(|| PrivatePeerError::NoPeerId(s.to_string()))?;
        Ok(Self {
            id,
            addr: Some(addr),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "12D3KooWAjZGMxoTkVn4bWM1hh9wSeaDG1o9w7ET4q4frWncH4UR";

    #[test]
    fn reads_a_bare_peer_id() {
        let peer: PrivatePeer = ID.parse().unwrap();
        assert_eq!(peer.id.to_string(), ID);
        assert_eq!(peer.addr, None);
    }

    #[test]
    fn reads_a_multiaddress_with_a_peer_id() {
        let addr = format!("/ip4/172.30.0.20/tcp/8302/p2p/{ID}");
        let peer: PrivatePeer = addr.parse().unwrap();
        assert_eq!(peer.id.to_string(), ID);
        assert_eq!(peer.addr, Some(addr.parse().unwrap()));
    }

    #[test]
    fn refuses_a_multiaddress_without_a_peer_id() {
        assert_eq!(
            "/ip4/172.30.0.20/tcp/8302".parse::<PrivatePeer>(),
            Err(PrivatePeerError::NoPeerId(
                "/ip4/172.30.0.20/tcp/8302".into()
            ))
        );
    }

    #[test]
    fn refuses_text_that_is_no_peer() {
        assert!(matches!(
            "not-a-peer".parse::<PrivatePeer>(),
            Err(PrivatePeerError::NotAPeer(_))
        ));
        assert!(matches!(
            "/ip4/not-an-ip".parse::<PrivatePeer>(),
            Err(PrivatePeerError::NotAPeer(_))
        ));
    }
}
