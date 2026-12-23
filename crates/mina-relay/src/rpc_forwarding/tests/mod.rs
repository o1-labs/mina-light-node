//! Forwarding end to end on localhost: a producer kept private by a relay (the real relay
//! loop) opens RPC streams to it, and full nodes connected to the relay answer them.

mod idle_connections;
mod peer_event;
mod stream_peer;
mod stream_peer_handler;
mod test_peer;

use std::net::TcpListener;
use std::ops::ControlFlow;
use std::time::Duration;

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};

use crate::{
    subscribe_gossip_with, transport, P2pRegistry, PrivatePeer, PrivatePeers, RelayOptions,
};
use peer_event::PeerEvent;
use stream_peer::StreamPeer;
use stream_peer_handler::StreamPeerHandler;
use test_peer::TestPeer;

const CHAIN: &str = "rpc-forward-test";

/// A producer that answers RPC streams, as a daemon does, and a relay keeping it private
/// that has dialed it.
struct Setup {
    producer: TestPeer,
    relay: PeerId,
    relay_addr: Multiaddr,
    metrics: P2pRegistry,
}

impl Setup {
    async fn start() -> Self {
        let mut producer = TestPeer::start("producer", true).await;
        let metrics = P2pRegistry::default();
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
            private_peers: PrivatePeers::new(vec![PrivatePeer {
                id: producer.id,
                addr: Some(producer.addr.clone()),
            }]),
            p2p_metrics: Some(metrics.clone()),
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
                Some(Duration::from_secs(60)),
                |_, _| ControlFlow::Continue(()),
                |_| ControlFlow::Continue(()),
                ban_rx,
            )
            .await;
        });
        producer.connected_to(relay).await;
        Self {
            producer,
            relay,
            relay_addr: listen.with(Protocol::P2p(relay)),
            metrics,
        }
    }

    /// A full node that dials the relay, as nodes on the network do.
    async fn full_node(&self, name: &'static str, serves_rpcs: bool) -> TestPeer {
        let mut node = TestPeer::start(name, serves_rpcs).await;
        node.dial(self.relay_addr.clone());
        node.connected_to(self.relay).await;
        // Let the relay record the connection too.
        tokio::time::sleep(Duration::from_millis(300)).await;
        node
    }

    /// A sample of the relay's metrics, summed over its labels that contain `labels`.
    fn metrics_value(&self, name: &str, labels: &str) -> f64 {
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &self.metrics.read()).unwrap();
        text.lines()
            .filter(|line| {
                line.starts_with(&format!("{name}{{")) || line.starts_with(&format!("{name} "))
            })
            .filter(|line| line.contains(labels))
            .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
            .sum()
    }
}

#[tokio::test]
async fn forwards_a_private_peers_rpc_to_a_full_node_as_itself() {
    let setup = Setup::start().await;
    let mut node = setup.full_node("node", true).await;

    let answer = setup.producer.call(setup.relay, "best tip?").await;

    assert_eq!(answer, b"node: best tip?");
    assert_eq!(
        node.callers.try_recv().unwrap(),
        setup.relay,
        "the full node sees the relay, not the producer"
    );
}

#[tokio::test]
async fn refuses_rpc_streams_from_other_peers() {
    let setup = Setup::start().await;
    let node = setup.full_node("node", true).await;

    assert!(
        node.open(setup.relay).await.is_none(),
        "the relay must not forward RPCs for peers that are not private"
    );
}

#[tokio::test]
async fn asks_another_full_node_when_one_refuses() {
    let setup = Setup::start().await;
    // The oldest connection is asked first.
    let _refuses = setup.full_node("refuses", false).await;
    let _serves = setup.full_node("serves", true).await;

    let answer = setup.producer.call(setup.relay, "ledger?").await;

    assert_eq!(answer, b"serves: ledger?");
}

#[tokio::test]
async fn ends_the_stream_when_no_full_node_takes_it() {
    let setup = Setup::start().await;
    let _refuses = setup.full_node("refuses", false).await;

    let answer = setup.producer.call(setup.relay, "ledger?").await;

    assert!(answer.is_empty(), "got {answer:?}");
}

#[tokio::test]
async fn keeps_to_the_full_node_that_took_the_last_call() {
    let setup = Setup::start().await;
    // The oldest connection, asked first: it refuses the first call, then serves again.
    let mut older = setup.full_node("older", false).await;
    let mut newer = setup.full_node("newer", true).await;

    let first = setup.producer.call(setup.relay, "call 0").await;
    assert_eq!(first, b"newer: call 0");
    older.accept(true);
    for n in 1..3 {
        let answer = setup.producer.call(setup.relay, &format!("call {n}")).await;
        assert_eq!(answer, format!("newer: call {n}").as_bytes());
    }

    assert_eq!(
        std::iter::from_fn(|| newer.callers.try_recv().ok()).count(),
        3
    );
    assert!(older.callers.try_recv().is_err());
}

#[tokio::test]
async fn shows_what_it_forwards_in_its_metrics() {
    let setup = Setup::start().await;
    let _refuses = setup.full_node("refuses", false).await;
    let _serves = setup.full_node("serves", true).await;

    let answer = setup.producer.call(setup.relay, "ledger?").await;
    assert_eq!(answer, b"serves: ledger?");
    // The relay counts the stream's end after the producer has read the answer.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let metric = |name, labels| setup.metrics_value(name, labels);
    assert_eq!(metric("mina_relay_private_peers", ""), 1.0);
    assert_eq!(metric("mina_relay_private_peers_connected", ""), 1.0);
    assert_eq!(metric("mina_relay_rpc_full_nodes", ""), 2.0);
    assert_eq!(metric("mina_relay_rpc_streams_total", "forwarded"), 1.0);
    assert_eq!(metric("mina_relay_rpc_streams_total", "dropped"), 0.0);
    assert_eq!(
        metric("mina_relay_rpc_upstream_attempts_total", "refused"),
        1.0
    );
    assert_eq!(
        metric("mina_relay_rpc_upstream_attempts_total", "opened"),
        1.0
    );
    assert_eq!(metric("mina_relay_rpc_bytes_total", "to_full_node"), 7.0);
    assert_eq!(
        metric("mina_relay_rpc_bytes_total", "to_private_peer"),
        15.0
    );
    assert_eq!(metric("mina_relay_rpc_open_streams", ""), 0.0);
    assert_eq!(metric("mina_relay_rpc_stream_seconds_count", ""), 1.0);
}

#[tokio::test]
async fn counts_a_stream_no_full_node_took() {
    let setup = Setup::start().await;
    let _refuses = setup.full_node("refuses", false).await;

    let answer = setup.producer.call(setup.relay, "ledger?").await;

    assert!(answer.is_empty(), "got {answer:?}");
    assert_eq!(
        setup.metrics_value("mina_relay_rpc_streams_total", "dropped"),
        1.0
    );
    assert_eq!(
        setup.metrics_value("mina_relay_rpc_streams_total", "forwarded"),
        0.0
    );
}
