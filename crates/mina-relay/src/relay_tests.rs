//! A relay for a hidden block producer, end to end on localhost: the relay dials the
//! producer under its own fixed peer ID, and gossip crosses the relay both ways.

use std::net::TcpListener;
use std::ops::ControlFlow;
use std::time::Duration;

use libp2p::futures::StreamExt;
use libp2p::gossipsub::{self, IdentTopic};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::SwarmEvent;
use libp2p::{Multiaddr, PeerId, Swarm};
use tokio::sync::mpsc::UnboundedSender;

use crate::{
    subscribe_gossip_with, transport, P2pRegistry, PrivatePeer, PrivatePeers, RelayOptions,
    CONSENSUS_TOPIC,
};

const CHAIN: &str = "relay-test";

type Gossip = gossipsub::Behaviour;

/// A plain gossip node on the consensus topic: the producer, or a node out on the network.
fn gossip_node(dial: Option<Multiaddr>, config: gossipsub::Config) -> Swarm<Gossip> {
    let key = transport::generate_identity();
    let mut gossip =
        Gossip::new(gossipsub::MessageAuthenticity::Signed(key.clone()), config).unwrap();
    gossip.subscribe(&IdentTopic::new(CONSENSUS_TOPIC)).unwrap();
    let listen: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
    let pnet = format!("/coda/0.0.1/{CHAIN}");
    transport::swarm(key, pnet.as_bytes(), [listen], dial, gossip)
}

async fn listen_addr(node: &mut Swarm<Gossip>) -> Multiaddr {
    loop {
        if let SwarmEvent::NewListenAddr { address, .. } = node.select_next_some().await {
            return address;
        }
    }
}

pub(crate) fn free_port() -> u16 {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap().port()
}

/// Start a relay with discovery on, as on a real network, that keeps `producer` private,
/// on `listen`, under `key`, and publishes its metrics to `metrics`. Peers sent on the
/// returned channel are reported as having relayed an invalid block.
fn spawn_relay(
    key: transport::Keypair,
    producer: PrivatePeer,
    listen: Multiaddr,
    metrics: P2pRegistry,
) -> UnboundedSender<PeerId> {
    let relay = RelayOptions {
        key: Some(key),
        private_peers: PrivatePeers::new(vec![producer]),
        p2p_metrics: Some(metrics),
    };
    let (ban_tx, ban_rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        subscribe_gossip_with(
            relay,
            CHAIN,
            &[],
            Some(listen),
            true,
            Some(Duration::from_secs(60)),
            |_, _| ControlFlow::Continue(()),
            |_| ControlFlow::Continue(()),
            ban_rx,
        )
        .await;
    });
    ban_tx
}

/// A producer listening on localhost, and a relay keeping it private that has dialed it.
/// The producer treats the relay as an explicit peer, as a daemon given the relay with
/// `--direct-peer` does, so it refuses to join the relay's mesh. It also ignores the
/// relay's announcements of messages it holds (IHAVE), so it gets only what the relay
/// pushes to it: the relay has to push every message to its private peer.
struct Setup {
    producer: Swarm<Gossip>,
    producer_id: PeerId,
    relay_id: PeerId,
    relay_addr: Multiaddr,
    ban: UnboundedSender<PeerId>,
    metrics: P2pRegistry,
}

async fn connected_relay() -> Setup {
    let producer_config = gossipsub::ConfigBuilder::default()
        .max_ihave_messages(0)
        .build()
        .unwrap();
    let mut producer = gossip_node(None, producer_config);
    let producer_id = *producer.local_peer_id();
    let producer_addr = listen_addr(&mut producer)
        .await
        .with(Protocol::P2p(producer_id));

    let relay_key = transport::generate_identity();
    let relay_id = relay_key.public().to_peer_id();
    producer.behaviour_mut().add_explicit_peer(&relay_id);
    let relay_addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{}", free_port())
        .parse()
        .unwrap();
    let private = PrivatePeer {
        id: producer_id,
        addr: Some(producer_addr),
    };
    let metrics = P2pRegistry::default();
    let ban = spawn_relay(relay_key, private, relay_addr.clone(), metrics.clone());

    // The producer never dials anyone: the relay has to dial it, as itself.
    let connected = async {
        loop {
            if let SwarmEvent::ConnectionEstablished { peer_id, .. } =
                producer.select_next_some().await
            {
                return peer_id;
            }
        }
    };
    let peer = tokio::time::timeout(Duration::from_secs(20), connected)
        .await
        .expect("the relay never dialed the producer");
    assert_eq!(peer, relay_id, "the relay dials under the key it was given");
    Setup {
        producer,
        producer_id,
        relay_id,
        relay_addr,
        ban,
        metrics,
    }
}

/// Whether `event` is a gossip message first published by `author`.
fn from_author<E>(event: &SwarmEvent<gossipsub::Event, E>, author: PeerId) -> bool {
    matches!(
        event,
        SwarmEvent::Behaviour(gossipsub::Event::Message { message, .. })
            if message.source == Some(author)
    )
}

#[tokio::test]
async fn relays_gossip_both_ways_for_a_private_peer_it_dials() {
    let Setup {
        mut producer,
        producer_id,
        relay_id,
        relay_addr,
        ban: _ban,
        ..
    } = connected_relay().await;
    let deadline = tokio::time::sleep(Duration::from_secs(30));
    tokio::pin!(deadline);

    let relay = relay_addr.with(Protocol::P2p(relay_id));
    let mut network = gossip_node(Some(relay), gossipsub::Config::default());
    let network_id = *network.local_peer_id();
    let topic = IdentTopic::new(CONSENSUS_TOPIC);
    let mut publish = tokio::time::interval(Duration::from_millis(300));
    let (mut out_reached_network, mut in_reached_producer) = (false, false);
    for n in 0.. {
        tokio::select! {
            _ = &mut deadline => panic!(
                "gossip did not cross the relay: producer -> network {out_reached_network}, \
                 network -> producer {in_reached_producer}"
            ),
            _ = publish.tick() => {
                // Fails until the peers learn each other's topics; publish again next tick.
                let _ = producer.behaviour_mut().publish(topic.clone(), format!("out {n}"));
                let _ = network.behaviour_mut().publish(topic.clone(), format!("in {n}"));
            }
            event = producer.select_next_some() => {
                in_reached_producer |= from_author(&event, network_id);
            }
            event = network.select_next_some() => {
                out_reached_network |= from_author(&event, producer_id);
            }
        }
        if out_reached_network && in_reached_producer {
            break;
        }
    }
}

#[tokio::test]
async fn never_bans_a_private_peer() {
    let Setup {
        mut producer,
        producer_id,
        ban,
        ..
    } = connected_relay().await;
    ban.send(producer_id).unwrap();
    let closed = async {
        loop {
            if let SwarmEvent::ConnectionClosed { .. } = producer.select_next_some().await {
                return;
            }
        }
    };
    assert!(
        tokio::time::timeout(Duration::from_secs(3), closed)
            .await
            .is_err(),
        "the relay dropped its private peer after a ban request"
    );
}

/// The blocks the relay counted as published by its private peer.
fn blocks_published(metrics: &P2pRegistry) -> f64 {
    let mut text = String::new();
    prometheus_client::encoding::text::encode(&mut text, &metrics.read()).unwrap();
    text.lines()
        .find(|line| line.starts_with("mina_relay_private_peer_messages_total{kind=\"block\"}"))
        .and_then(|line| line.rsplit(' ').next()?.parse().ok())
        .unwrap_or(0.0)
}

#[tokio::test]
async fn counts_the_blocks_a_private_peer_publishes() {
    let Setup {
        mut producer,
        metrics,
        ban: _ban,
        ..
    } = connected_relay().await;
    let topic = IdentTopic::new(CONSENSUS_TOPIC);
    // A block's tag, 0, is byte 8 of the payload.
    let block = [[0u8; 8].as_slice(), &[0, 7, 7]].concat();
    let deadline = tokio::time::sleep(Duration::from_secs(20));
    tokio::pin!(deadline);
    let mut publish = tokio::time::interval(Duration::from_millis(300));
    while blocks_published(&metrics) == 0.0 {
        tokio::select! {
            _ = &mut deadline => panic!("the relay never counted the producer's block"),
            _ = publish.tick() => {
                // Fails until the producer learns the relay's topics; again next tick.
                let _ = producer.behaviour_mut().publish(topic.clone(), block.clone());
            }
            _ = producer.select_next_some() => {}
        }
    }
}
