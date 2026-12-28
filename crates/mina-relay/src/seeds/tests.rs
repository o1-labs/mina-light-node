//! The node and its seeds, end to end on localhost.

use std::ops::ControlFlow;
use std::time::Duration;

use libp2p::futures::StreamExt;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::{dummy, SwarmEvent};
use libp2p::Multiaddr;
use tokio::sync::watch;

use crate::broadcast::broadcast_tx;
use crate::relay_tests::free_port;
use crate::{subscribe_gossip_with, transport, RelayOptions};

const CHAIN: &str = "seed-test";

/// Start a seed that counts the connections made to it, and closes each one at once if
/// `full`, as a seed with no room for more peers does. Returns its address and the count.
async fn spawn_seed(full: bool) -> (Multiaddr, watch::Receiver<usize>) {
    spawn_seed_on(0, transport::generate_identity(), full).await
}

async fn spawn_seed_on(
    port: u16,
    key: transport::Keypair,
    full: bool,
) -> (Multiaddr, watch::Receiver<usize>) {
    let id = key.public().to_peer_id();
    let listen: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
    let pnet = format!("/coda/0.0.1/{CHAIN}");
    let mut seed = transport::swarm(key, pnet.as_bytes(), [listen], [], dummy::Behaviour);
    let address = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = seed.select_next_some().await {
            break address.with(Protocol::P2p(id));
        }
    };
    let (count, connections) = watch::channel(0);
    tokio::spawn(async move {
        loop {
            if let SwarmEvent::ConnectionEstablished { peer_id, .. } = seed.select_next_some().await
            {
                count.send_modify(|n| *n += 1);
                if full {
                    let _ = seed.disconnect_peer_id(peer_id);
                }
            }
        }
    });
    (address, connections)
}

/// Run a node on `seeds` for `time`.
async fn run_node(seeds: &[&Multiaddr], discover: bool, time: Duration) {
    let seeds: Vec<String> = seeds.iter().map(ToString::to_string).collect();
    let seeds: Vec<&str> = seeds.iter().map(String::as_str).collect();
    let (_ban, ban_rx) = tokio::sync::mpsc::unbounded_channel();
    subscribe_gossip_with(
        RelayOptions::default(),
        CHAIN,
        &seeds,
        None,
        discover,
        Some(time),
        |_, _| ControlFlow::Continue(()),
        |_| ControlFlow::Continue(()),
        ban_rx,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_seed_is_left_alone_for_a_while() {
    let (full, dials) = spawn_seed(true).await;
    // The first wait is 5 to 10 s, the second one 10 to 20 s.
    run_node(&[&full], false, Duration::from_secs(14)).await;
    assert_eq!(*dials.borrow(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_seed_that_was_down_is_dialed_until_it_is_back() {
    let key = transport::generate_identity();
    let id = key.public().to_peer_id();
    let port = free_port();
    let address: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}/p2p/{id}")
        .parse()
        .unwrap();
    let time = Duration::from_secs(16);
    let back = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        spawn_seed_on(port, key, false).await.1
    };
    let seeds = [&address];
    let ((), dials) = tokio::join!(run_node(&seeds, false, time), back);
    assert_eq!(*dials.borrow(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connected_seed_is_not_dialed_again_when_another_hangs_up() {
    let (full, _) = spawn_seed(true).await;
    let (healthy, dials) = spawn_seed(false).await;
    run_node(&[&full, &healthy], false, Duration::from_secs(8)).await;
    assert_eq!(*dials.borrow(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_seed_given_without_a_peer_id_is_dialed_once() {
    let (mut address, dials) = spawn_seed(false).await;
    address.pop();
    run_node(&[&address], false, Duration::from_secs(8)).await;
    assert_eq!(*dials.borrow(), 1);
}

// Gossipsub also dials the seeds it knows by peer ID, but not this one: only the seed dialer
// can dial it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_seed_given_without_a_peer_id_is_dialed_again_later() {
    let (mut full, dials) = spawn_seed(true).await;
    full.pop();
    run_node(&[&full], false, Duration::from_secs(14)).await;
    assert_eq!(*dials.borrow(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_looks_for_other_peers_leaves_a_full_seed_alone_too() {
    let (full, dials) = spawn_seed(true).await;
    run_node(&[&full], true, Duration::from_secs(8)).await;
    let dials = *dials.borrow();
    assert!((1..=6).contains(&dials), "dialed {dials} times in 8 s");
}

#[tokio::test(flavor = "multi_thread")]
async fn sending_a_transaction_leaves_a_full_seed_alone_too() {
    let (mut full, dials) = spawn_seed(true).await;
    full.pop();
    let time = Duration::from_secs(14);
    let sent = broadcast_tx(CHAIN, &[&full.to_string()], vec![], time, time).await;
    assert!(sent.is_err(), "there was no peer to send it to");
    assert_eq!(*dials.borrow(), 2);
}
