//! The relay loop publishes its swarm's metrics: a peer connects and gossips, and the
//! registry shows the connection, the bytes and gossipsub's topic.

use std::net::TcpListener;
use std::ops::ControlFlow;
use std::time::Duration;

use libp2p::futures::StreamExt;
use libp2p::gossipsub::{self, IdentTopic};
use libp2p::multiaddr::Protocol;
use libp2p::Multiaddr;
use prometheus_client::encoding::text::encode;

use crate::{subscribe_gossip_with, transport, P2pRegistry, RelayOptions, CONSENSUS_TOPIC};

const CHAIN: &str = "metrics-test";

/// The sum of a metric's samples in OpenMetrics text, over all its labels.
fn sample(text: &str, name: &str) -> Option<f64> {
    let values: Vec<f64> = text
        .lines()
        .filter(|line| {
            line.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(' ') || rest.starts_with('{'))
        })
        .filter_map(|line| line.rsplit(' ').next()?.parse().ok())
        .collect();
    (!values.is_empty()).then(|| values.iter().sum())
}

fn rendered(registry: &P2pRegistry) -> String {
    let mut text = String::new();
    encode(&mut text, &registry.read()).unwrap();
    text
}

#[tokio::test]
async fn publishes_the_connections_bytes_and_topics_of_its_swarm() {
    let p2p_metrics = P2pRegistry::default();
    let key = transport::generate_identity();
    let relay = key.public().to_peer_id();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let listen: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
    let options = RelayOptions {
        key: Some(key),
        p2p_metrics: Some(p2p_metrics.clone()),
        ..Default::default()
    };
    let (_ban, ban_rx) = tokio::sync::mpsc::unbounded_channel();
    let relay_listen = listen.clone();
    tokio::spawn(async move {
        subscribe_gossip_with(
            options,
            CHAIN,
            &[],
            Some(relay_listen),
            true,
            Some(Duration::from_secs(30)),
            |_, _| ControlFlow::Continue(()),
            |_| ControlFlow::Continue(()),
            ban_rx,
        )
        .await;
    });

    // A node on the network that dials the relay and joins its topic.
    let peer_key = transport::generate_identity();
    let mut gossip: gossipsub::Behaviour = gossipsub::Behaviour::new(
        gossipsub::MessageAuthenticity::Signed(peer_key.clone()),
        gossipsub::Config::default(),
    )
    .unwrap();
    gossip.subscribe(&IdentTopic::new(CONSENSUS_TOPIC)).unwrap();
    let pnet = format!("/coda/0.0.1/{CHAIN}");
    let mut peer = transport::swarm(
        peer_key,
        pnet.as_bytes(),
        None::<Multiaddr>,
        None::<Multiaddr>,
        gossip,
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    peer.dial(listen.with(Protocol::P2p(relay))).unwrap();
    tokio::spawn(async move {
        loop {
            peer.select_next_some().await;
        }
    });

    let mut text = String::new();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        text = rendered(&p2p_metrics);
        let connected = sample(&text, "libp2p_swarm_connections_established_total");
        let inbound = sample(&text, "libp2p_bandwidth_inbound_bytes_total");
        if connected >= Some(1.0) && inbound > Some(0.0) {
            break;
        }
    }
    assert!(
        sample(&text, "libp2p_swarm_connections_established_total") >= Some(1.0),
        "{text}"
    );
    assert!(
        sample(&text, "libp2p_bandwidth_inbound_bytes_total") > Some(0.0),
        "{text}"
    );
    assert!(
        sample(&text, "libp2p_bandwidth_outbound_bytes_total") > Some(0.0),
        "{text}"
    );
    assert!(
        sample(&text, "libp2p_gossipsub_topic_subscription_status") == Some(1.0),
        "{text}"
    );
}

#[test]
fn an_unpublished_registry_is_empty() {
    assert_eq!(rendered(&P2pRegistry::default()), "# EOF\n");
}
