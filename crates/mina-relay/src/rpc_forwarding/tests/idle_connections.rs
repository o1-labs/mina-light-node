//! Which connections the swarm closes once they are idle, on real ones over localhost.

use std::time::Duration;

use libp2p::futures::StreamExt;
use libp2p::swarm::{dummy, NetworkBehaviour, SwarmEvent};
use libp2p::{noise, tcp, yamux, PeerId, Swarm, SwarmBuilder};

use crate::metrics::RpcMetrics;
use crate::rpc_forwarding::RpcForward;
use crate::{PrivatePeer, PrivatePeers};

const IDLE: Duration = Duration::from_millis(200);

fn node<B: NetworkBehaviour>(
    behaviour: impl FnOnce(PeerId) -> B,
    idle_timeout: Duration,
) -> Swarm<B> {
    SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|key| behaviour(key.public().to_peer_id()))
        .unwrap()
        .with_swarm_config(|config| config.with_idle_connection_timeout(idle_timeout))
        .build()
}

/// Whether a relay that keeps `private` still has its connection to a silent peer long after
/// the idle timeout.
async fn stays_connected(is_private: bool) -> bool {
    let mut peer = node(|_| dummy::Behaviour, Duration::MAX);
    let private = is_private.then(|| PrivatePeer {
        id: *peer.local_peer_id(),
        addr: None,
    });
    let private = PrivatePeers::new(private.into_iter().collect());
    let mut relay = node(|_| RpcForward::new(&private, RpcMetrics::default()), IDLE);
    relay
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();
    let addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = relay.select_next_some().await {
            break address;
        }
    };
    peer.dial(addr).unwrap();
    tokio::spawn(async move {
        loop {
            peer.select_next_some().await;
        }
    });
    while !matches!(
        relay.select_next_some().await,
        SwarmEvent::ConnectionEstablished { .. }
    ) {}
    let closed = async {
        while !matches!(
            relay.select_next_some().await,
            SwarmEvent::ConnectionClosed { .. }
        ) {}
    };
    tokio::time::timeout(IDLE * 10, closed).await.is_err()
}

#[tokio::test]
async fn keeps_a_silent_private_peer_connected() {
    assert!(stays_connected(true).await);
}

#[tokio::test]
async fn lets_go_of_other_silent_peers() {
    assert!(!stays_connected(false).await);
}
