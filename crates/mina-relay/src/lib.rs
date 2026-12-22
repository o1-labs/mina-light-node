//! Live block source: connect to a Mina network over its libp2p gossip and hand
//! each block (NewState) message to a callback. Used by the `mina-relay`
//! binary (save to disk) and by `mina-verify-monitor` (verify-before-ingest).

pub mod broadcast;
pub mod key_file;
mod key_file_error;
pub mod mempool;
pub mod metrics;
mod private_peer;
mod private_peer_alias;
mod private_peer_error;
mod private_peer_watch;
mod private_peers;
mod relay_options;
#[cfg(test)]
mod relay_tests;
mod routing;
mod rpc_forwarding;
mod transport;

use std::ops::ControlFlow;
use std::time::Duration;

use libp2p::kad::{self, store::MemoryStore};
use libp2p::swarm::{NetworkBehaviour, THandlerErr};
use libp2p::{
    futures::StreamExt, gossipsub, multiaddr::Protocol, swarm::SwarmEvent, StreamProtocol, Swarm,
};
use transport::ed25519::{Keypair as EdKeypair, SecretKey};

/// Peer identity + multiaddr (re-exported so consumers name them without a libp2p dep).
pub use libp2p::{Multiaddr, PeerId};

/// A node's libp2p key, as [`key_file::load_or_create`] returns it.
pub use libp2p::identity::Keypair;

pub use key_file_error::KeyFileError;
pub use metrics::P2pRegistry;
pub use private_peer::PrivatePeer;
pub use private_peer_alias::PrivatePeerAlias;
pub use private_peer_error::PrivatePeerError;
pub use private_peers::PrivatePeers;
pub use relay_options::RelayOptions;

/// The Mina libp2p RPC client (`get_best_tip`, `answer_sync_ledger_query`). It lives in
/// `mina-verify-capture`, which is as proof-systems-agnostic as this crate; re-exported
/// so there is one copy of it.
pub use mina_verify_capture::{rpc, rpc_net};

/// Mina's DHT protocol — prefix `/coda` (the daemon sets `dht.ProtocolPrefix("/coda")`),
/// so peers answer Kademlia queries on `/coda/kad/1.0.0`. Used to discover peers beyond
/// the seeds (eclipse / censorship resistance) — the seeds are only bootstrap nodes.
const KAD_PROTOCOL: StreamProtocol = StreamProtocol::new("/coda/kad/1.0.0");

/// gossip (blocks + pool diffs) + Kademlia peer discovery + forwarding of private peers'
/// RPCs, on one swarm.
#[derive(NetworkBehaviour)]
struct NodeBehaviour {
    gossipsub: gossipsub::Behaviour,
    kad: kad::Behaviour<MemoryStore>,
    rpc_forward: rpc_forwarding::RpcForward,
}

/// The `/p2p/<peer-id>` component of a multiaddr, if present.
fn peer_id_of(addr: &Multiaddr) -> Option<PeerId> {
    addr.iter().find_map(|p| match p {
        Protocol::P2p(id) => Some(id),
        _ => None,
    })
}

/// Live devnet chain id, post-Mesa (matches `daemonStatus.chainId`).
pub const DEVNET_CHAIN_ID: &str =
    "ebfce0d570bc22eb041e1a7b0a46bbc3ed5d0a1030ef2ab5e36eef908b93eba8";

/// Devnet seed peers (`bootnodes.minaprotocol.com/networks/devnet.txt`).
pub const DEVNET_PEERS: &[&str] = &[
    "/dns4/seed-1.devnet.gcp.o1test.net/tcp/10003/p2p/12D3KooWAdgYL6hv18M3iDBdaK1dRygPivSfAfBNDzie6YqydVbs",
    "/dns4/seed-2.devnet.gcp.o1test.net/tcp/32012/p2p/12D3KooWLjs54xHzVmMmGYb7W5RVibqbwD1co7M2ZMfPgPm7iAag",
    "/dns4/seed-3.devnet.gcp.o1test.net/tcp/32013/p2p/12D3KooWEiGVAFC7curXWXiGZyMWnZK9h8BKr88U8D5PKV3dXciv",
];

/// Live mainnet chain id, post-Mesa (matches `daemonStatus.chainId`).
pub const MAINNET_CHAIN_ID: &str =
    "0718f61ab88f9d0fa643ff4dc3a3d5998dd6d51a6008b2b0339b0dbb26133886";

/// Mainnet seed peers (`bootnodes.minaprotocol.com/networks/mainnet.txt`).
pub const MAINNET_PEERS: &[&str] = &[
    "/dns4/mina-mainnet-seed.staketab.com/tcp/10003/p2p/12D3KooWSDTiXcdBVpN12ZqXJ49qCFp8zB1NnovuhZu6A28GLF1J",
    "/dns4/mina-seed.bitcat.network/tcp/10001/p2p/12D3KooWQzozNTDKL7MqUh6Nh11GMA4pQhRCAsNTRWxCAzAi4VbE",
    "/dns4/seed-1.mainnet.gcp.o1test.net/tcp/10003/p2p/12D3KooWJPpzTxxYaWThidUPkGqyrD1E1kjx48pbqdnUbpQZFczy",
    "/dns4/seed-2.mainnet.gcp.o1test.net/tcp/32002/p2p/12D3KooWSYD3dMCDvxD35N3tVBrFb1rqwCcDSJEdZyZSJbSNnjYo",
    "/dns4/seed-3.mainnet.gcp.o1test.net/tcp/32003/p2p/12D3KooWC8gniu1zHQyhPUqVSXWBg12csjBnPPFK8cTfaF4aizh6",
    "/dns4/seed-4.mainnet.gcp.o1test.net/tcp/10003/p2p/12D3KooWG3xHqa1J4spNkkDk4yS3VmUiCA2pxM4xHyEeKccNcGfK",
    "/dns4/seed-5.mainnet.gcp.o1test.net/tcp/32005/p2p/12D3KooWDdefyGobrv78TM97KFKw8m21nzKtcFhBsEjLb9wxcAVC",
    "/dns4/seed-6.mainnet.gcp.o1test.net/tcp/32006/p2p/12D3KooWSjWwzwQNQ9i7WKxE4NJfwCguNwhfJ7ec3YUx3FCtXkKa",
    "/dns4/seed.minataur.net/tcp/8302/p2p/12D3KooWNyExDzG8T1BYXHpXQS66kaw3zi6qi5Pg9KD3GEyHW5FF",
    "/dns4/seed.piconbello.com/tcp/10001/p2p/12D3KooWRFac2AztcTeen2DYNwnTrmVBvwNDsRiFpDVdTkwdFAHP",
];

/// Live mesa-mut (hardfork upgrade) chain id. testnet-signed; pre-fork it tracks
/// mainnet. Peers are dynamic — these are a live snapshot and may rotate.
pub const MESA_MUT_CHAIN_ID: &str =
    "8b8ccbf273ef48aa0193ed634e69540657f0fc4292c9919a54b76a21b104abb2";

/// mesa-mut peers (live snapshot; no stable published seeds for this network).
pub const MESA_MUT_PEERS: &[&str] = &[
    "/ip4/57.129.147.16/tcp/8302/p2p/12D3KooWAhy6QE9Re1dJwQiU6QMooVA9hTPN2HxJsnSjBQALANFv",
    "/ip4/194.87.21.152/tcp/8302/p2p/12D3KooWKPYJknMVauxpvWpwt4E1SUXr9fsjAN8YaYHaCv1FTFjg",
    "/ip4/37.27.109.20/tcp/8302/p2p/12D3KooWBZrHAfHDvtWUqW2ngSsQfHtyHqzQzxyQEvsjZygdCV9N",
    "/ip4/65.21.197.119/tcp/8302/p2p/12D3KooWF2sNkn1urFsQvB9GMSQCpkMMzuYvhqcWknWK6fUdYWE7",
    "/ip4/65.109.53.139/tcp/8302/p2p/12D3KooWGUjdTjajTMMzz8tJfCWTLcayDaixzWYEHLaB8gQwZrsy",
];

/// The consensus-messages gossip topic (blocks + pool diffs).
pub const CONSENSUS_TOPIC: &str = "coda/consensus-messages/0.0.1";

/// `(chain_id, seed peers)` for a network name ("devnet" / "mainnet" / "mesa-mut").
pub fn network_seeds(network: &str) -> Option<(&'static str, &'static [&'static str])> {
    match network {
        "devnet" => Some((DEVNET_CHAIN_ID, DEVNET_PEERS)),
        "mainnet" => Some((MAINNET_CHAIN_ID, MAINNET_PEERS)),
        "mesa-mut" => Some((MESA_MUT_CHAIN_ID, MESA_MUT_PEERS)),
        _ => None,
    }
}

/// Whether a raw consensus-gossip payload is a `NewState` (block) message.
///
/// The on-wire form is `[8-byte LE length][GossipNetMessageV2 binprot]`; the binprot
/// enum tag sits at offset 8 and `0` is the `NewState` variant (1 = snark-pool diff,
/// 2 = tx-pool diff). A full decode happens later in the verifier — this is the cheap
/// prefilter [`subscribe_blocks`] uses to skip non-block traffic.
pub fn is_new_state_payload(data: &[u8]) -> bool {
    data.get(8) == Some(&0)
}

/// Connect to a Mina network over gossip and invoke `on_block` with the raw gossip
/// payload of each `NewState` (block). Thin wrapper over [`subscribe_gossip`] that
/// filters to the block tag (`0`); the payload is in the exact form
/// [`mina_verify::header_from_gossip_payload`] expects.
pub async fn subscribe_blocks<F, T>(
    chain_id: &str,
    peers: &[&str],
    deadline: Option<Duration>,
    mut on_block: F,
    on_tick: T,
) where
    F: FnMut(&[u8]) -> ControlFlow<()>,
    T: FnMut(usize) -> ControlFlow<()>,
{
    // The headless block path doesn't ban peers; hold the sender so the receiver never
    // fires (and isn't seen as closed).
    let (_ban_tx, ban_rx) = tokio::sync::mpsc::unbounded_channel();
    // Headless block consumers (save-to-disk / dump) don't relay — dial-only, but keep
    // discovery on to reach the wider network.
    subscribe_gossip(
        chain_id,
        peers,
        None,
        true,
        deadline,
        |_src, data| {
            if is_new_state_payload(data) {
                on_block(data)
            } else {
                ControlFlow::Continue(())
            }
        },
        on_tick,
        ban_rx,
    )
    .await
}

/// Connect to a Mina network over gossip and invoke `on_msg` with the raw payload
/// (`[8-byte len][GossipNetMessageV2 binprot]`) of **every** gossip message — blocks
/// (tag 0), snark-pool diffs (1), and transaction-pool diffs (2). Discriminate on
/// `data[8]`; decode with [`mina_p2p_messages::gossip::GossipNetMessageV2`] (e.g.
/// [`crate::mempool::tx_pool_diff_from_gossip`] for pending transactions).
///
/// Runs until `on_msg` returns [`ControlFlow::Break`] or `deadline` elapses.
/// `on_msg` receives the gossip **propagation source** (the peer that relayed the
/// message to us) and the raw payload. Peers sent on `ban_rx` are disconnected and
/// blocklisted — the caller uses this to evict peers that relay invalid-proof blocks
/// (reactive verification). Pass a never-firing receiver (hold its sender) to disable.
// TODO: the network knobs (listen/discover/deadline/ban_rx) are due to fold into a
// `GossipConfig` struct — enough of them now that positional args are error-prone.
#[allow(clippy::too_many_arguments)]
pub async fn subscribe_gossip<F, T>(
    chain_id: &str,
    peers: &[&str],
    listen: Option<Multiaddr>,
    discover: bool,
    deadline: Option<Duration>,
    on_msg: F,
    on_tick: T,
    ban_rx: tokio::sync::mpsc::UnboundedReceiver<PeerId>,
) where
    F: FnMut(PeerId, &[u8]) -> ControlFlow<()>,
    T: FnMut(usize) -> ControlFlow<()>,
{
    subscribe_gossip_with(
        RelayOptions::default(),
        chain_id,
        peers,
        listen,
        discover,
        deadline,
        on_msg,
        on_tick,
        ban_rx,
    )
    .await
}

/// [`subscribe_gossip`] with the node's own key and private peers: what a relay for a
/// hidden block producer runs. Each private peer is an explicit gossip peer, so every
/// message is passed to it and taken from it. One with an address is dialed, and dialed
/// again while it is not connected. A private peer is never banned and never enters the
/// Kademlia routing table, so this node never names it to other peers. The RPC streams a
/// private peer opens, to catch up or bootstrap, are forwarded to a full node.
#[allow(clippy::too_many_arguments)]
pub async fn subscribe_gossip_with<F, T>(
    relay: RelayOptions,
    chain_id: &str,
    peers: &[&str],
    listen: Option<Multiaddr>,
    discover: bool,
    deadline: Option<Duration>,
    mut on_msg: F,
    mut on_tick: T,
    mut ban_rx: tokio::sync::mpsc::UnboundedReceiver<PeerId>,
) where
    F: FnMut(PeerId, &[u8]) -> ControlFlow<()>,
    T: FnMut(usize) -> ControlFlow<()>,
{
    let peers: Vec<Multiaddr> = peers
        .iter()
        .map(|s| s.parse().expect("valid multiaddr"))
        .collect();

    let RelayOptions {
        key,
        private_peers,
        p2p_metrics,
    } = relay;
    let local_key = key.unwrap_or_else(|| EdKeypair::from(SecretKey::generate()).into());
    let local_peer_id = local_key.public().to_peer_id();
    log::info!("local peer id: {local_peer_id}");
    let mut swarm_metrics = metrics::SwarmMetrics::new();

    let gossipsub: gossipsub::Behaviour = {
        let cfg = gossipsub::ConfigBuilder::default()
            .max_transmit_size(1024 * 1024 * 32)
            .build()
            .expect("valid gossipsub config");
        gossipsub::Behaviour::new_with_metrics(
            gossipsub::MessageAuthenticity::Signed(local_key.clone()),
            cfg,
            swarm_metrics.gossipsub_registry(),
            gossipsub::MetricsConfig::default(),
        )
        .expect("gossipsub behaviour")
    };

    // Kademlia, on Mina's `/coda/kad/1.0.0`, seeded from the bootstrap peers — so we
    // discover the wider network instead of sitting on just the 2-3 seeds.
    let kad: kad::Behaviour<MemoryStore> = {
        let mut k = kad::Behaviour::with_config(
            local_peer_id,
            MemoryStore::new(local_peer_id),
            routing::kad_config(&private_peers),
        );
        routing::add_seeds(&mut k, &peers, &private_peers);
        k
    };

    let relay_metrics = metrics::RelayMetrics::register(&mut swarm_metrics.registry);
    let behaviour = NodeBehaviour {
        gossipsub,
        kad,
        rpc_forward: rpc_forwarding::RpcForward::new(&private_peers, relay_metrics.rpc.clone()),
    };

    // pnet PSK = Blake2b256("/coda/0.0.1/" || chain_id); transport::swarm hashes the
    // bytes we pass with no prefix, so prepend it here.
    let pnet_input = format!("/coda/0.0.1/{chain_id}");
    if let Some(addr) = &listen {
        log::info!("listening for inbound p2p on {addr}");
    }
    let (mut swarm, bandwidth) = transport::swarm_with_bandwidth(
        local_key,
        pnet_input.as_bytes(),
        listen,
        peers.iter().cloned(),
        behaviour,
    );
    let metrics::SwarmMetrics {
        mut registry,
        libp2p: libp2p_metrics,
    } = swarm_metrics;
    registry.register_collector(Box::new(metrics::BandwidthCollector::new(bandwidth)));
    if let Some(p2p_metrics) = &p2p_metrics {
        p2p_metrics.replace(registry);
    }

    let topic = gossipsub::IdentTopic::new(CONSENSUS_TOPIC);
    swarm.behaviour_mut().gossipsub.subscribe(&topic).unwrap();
    for peer in &peers {
        if let Some(peer_id) = peer_id_of(peer) {
            swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
        }
    }
    for peer in private_peers.iter() {
        swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer.id);
    }
    dial_private_peers(&mut swarm, &private_peers);
    // Discovery mode: fill the routing table from the seeds, then expand across the DHT.
    // Static-peer mode (`discover == false`) skips this: the node peers ONLY with the
    // configured set (e.g. an exchange hooking up to a trusted relay fleet) — predictable
    // topology, fixed egress allowlist, no dialing of strangers. Trades wider-network
    // liveness/eclipse-resistance for operational control; safety is unaffected (every
    // block is still proof-verified regardless of who relayed it).
    if discover {
        let _ = swarm.behaviour_mut().kad.bootstrap();
    } else {
        log::info!(
            "static-peer mode: discovery off, peering only with {} configured peer(s)",
            peers.len()
        );
    }

    let sleep = async {
        match deadline {
            Some(d) => tokio::time::sleep(d).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(sleep);
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    // 30s cadence: DHT probe for new peers (discovery mode) or a re-dial of the fixed
    // peer set (static mode).
    let mut discover_tick = tokio::time::interval(Duration::from_secs(30));
    let mut connected = std::collections::HashSet::new();
    // Peers evicted for relaying invalid-proof blocks — never re-dialed/re-accepted.
    let mut banned: std::collections::HashSet<PeerId> = std::collections::HashSet::new();
    let mut private_watch =
        private_peer_watch::PrivatePeerWatch::new(private_peers.clone(), relay_metrics.clone());

    loop {
        tokio::select! {
            _ = &mut sleep => { log::info!("deadline reached"); break; }
            _ = tick.tick() => {
                // periodic wake — emit a heartbeat (with the live peer count) / cancel while idle.
                if let ControlFlow::Break(()) = on_tick(connected.len()) { break; }
            }
            _ = discover_tick.tick() => {
                if discover {
                    // Probe the DHT for new peers (a query for a random key walks the
                    // network and surfaces fresh routing entries we then dial).
                    log::info!("peers connected: {} (kad discovery)", connected.len());
                    let _ = swarm.behaviour_mut().kad.get_closest_peers(PeerId::random());
                } else {
                    // Static mode: no discovery to lean on, so persistently re-dial the
                    // fixed peer set — a peer that was down at disconnect (or never came
                    // up) is retried every tick, not just once on ConnectionClosed.
                    for addr in &peers {
                        if peer_id_of(addr).is_none_or(|pid| !connected.contains(&pid)) {
                            let _ = swarm.dial(addr.clone());
                        }
                    }
                }
                dial_private_peers(&mut swarm, &private_peers);
            }
            maybe_ban = ban_rx.recv() => {
                if let Some(peer) = maybe_ban {
                    if private_peers.contains(&peer) {
                        // A private peer is the operator's own node, which reaches the
                        // network only through this one: banning it would cut it off.
                        log::warn!("{peer} relayed an invalid-proof block; not banning (private peer)");
                        continue;
                    }
                    // Don't auto-ban in static mode: the configured peers are trusted
                    // infra, so a transient bad block must not evict your own hub.
                    if !discover {
                        log::warn!("{peer} relayed an invalid-proof block; not banning (static-peer mode trusts configured peers)");
                    } else if banned.insert(peer) {
                        log::warn!("banning {peer} (relayed invalid-proof block)");
                        let _ = swarm.disconnect_peer_id(peer);
                        swarm.behaviour_mut().kad.remove_peer(&peer);
                    }
                }
            }
            ev = next_recorded(&mut swarm, &libp2p_metrics) => match ev {
                Some(SwarmEvent::Behaviour(NodeBehaviourEvent::Gossipsub(
                    gossipsub::Event::Message { propagation_source, message, .. },
                ))) => {
                    private_watch.message(&message);
                    // Every gossip message (block / snark-pool / tx-pool diff); the
                    // caller discriminates on data[8] (0=block, 1=snark, 2=tx-pool) and
                    // gets `propagation_source` so it can ban a peer that relays junk.
                    if let ControlFlow::Break(()) = on_msg(propagation_source, &message.data) {
                        break;
                    }
                }
                Some(SwarmEvent::Behaviour(NodeBehaviourEvent::Kad(
                    kad::Event::RoutingUpdated { peer, .. },
                ))) => {
                    // Discovered a peer — dial it to join the gossip mesh (kad supplies
                    // its addresses). More peers ⇒ better liveness / eclipse resistance.
                    // Ignored in static-peer mode: we never dial beyond the configured set.
                    if discover && !connected.contains(&peer) && !banned.contains(&peer) {
                        let _ = swarm.dial(peer);
                    }
                }
                Some(SwarmEvent::Behaviour(NodeBehaviourEvent::Kad(
                    kad::Event::RoutablePeer { peer, address },
                ))) => {
                    // With private peers we fill the routing table ourselves, without them.
                    routing::admit_routable(&mut swarm.behaviour_mut().kad, &private_peers, peer, address);
                }
                Some(SwarmEvent::Behaviour(NodeBehaviourEvent::RpcForward(pair))) => {
                    // A private peer's RPC stream and the one opened for it to a full node.
                    tokio::spawn(rpc_forwarding::pipe(pair, relay_metrics.rpc.clone()));
                }
                Some(SwarmEvent::ConnectionEstablished { peer_id, .. }) => {
                    private_watch.connection_established(peer_id);
                    // Enforce the ban even if something re-dialed a blocklisted peer.
                    if banned.contains(&peer_id) {
                        let _ = swarm.disconnect_peer_id(peer_id);
                    } else {
                        connected.insert(peer_id);
                    }
                }
                Some(SwarmEvent::ConnectionClosed { peer_id, num_established, .. }) => {
                    private_watch.connection_closed(peer_id, num_established);
                    connected.remove(&peer_id);
                    // Stay in the gossip mesh: re-dial the seeds when a link drops.
                    log::debug!("conn closed {peer_id}; re-dialing");
                    for addr in &peers {
                        let _ = swarm.dial(addr.clone());
                    }
                    dial_private_peers(&mut swarm, &private_peers);
                }
                Some(SwarmEvent::OutgoingConnectionError { peer_id, error, .. }) => {
                    log::debug!("dial error to {peer_id:?}: {error}");
                }
                Some(_) => {}
                None => break,
            }
        }
    }
}

/// The swarm's next event, once libp2p's metrics have recorded it.
async fn next_recorded(
    swarm: &mut Swarm<NodeBehaviour>,
    metrics: &libp2p::metrics::Metrics,
) -> Option<SwarmEvent<NodeBehaviourEvent, THandlerErr<NodeBehaviour>>> {
    use libp2p::metrics::Recorder;

    let event = swarm.next().await?;
    metrics.record(&event);
    match &event {
        SwarmEvent::Behaviour(NodeBehaviourEvent::Gossipsub(event)) => metrics.record(event),
        SwarmEvent::Behaviour(NodeBehaviourEvent::Kad(event)) => metrics.record(event),
        _ => {}
    }
    Some(event)
}

/// Dial the private peers that have an address and are not connected.
fn dial_private_peers(swarm: &mut Swarm<NodeBehaviour>, private: &PrivatePeers) {
    for peer in private.iter() {
        let Some(addr) = &peer.addr else { continue };
        if swarm.is_connected(&peer.id) {
            continue;
        }
        if let Err(e) = swarm.dial(addr.clone()) {
            log::debug!("dial private peer {addr}: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::Multiaddr;

    #[test]
    fn network_seeds_known_networks() {
        for net in ["devnet", "mainnet", "mesa-mut"] {
            let (chain_id, peers) = network_seeds(net).expect("known network");
            assert!(!peers.is_empty(), "{net} has seed peers");
            // chain id is a 32-byte hash rendered as 64 lowercase hex chars.
            assert_eq!(chain_id.len(), 64, "{net} chain id is 64 hex chars");
            assert!(
                chain_id.bytes().all(|b| b.is_ascii_hexdigit()),
                "{net} chain id is hex",
            );
        }
    }

    #[test]
    fn network_seeds_unknown_is_none() {
        assert!(network_seeds("nope").is_none());
        assert!(network_seeds("").is_none());
    }

    #[test]
    fn all_seed_peers_parse_as_multiaddrs() {
        // subscribe_gossip/fetch_best_tip `.parse().expect(...)` these; a malformed
        // constant would panic only at runtime, so pin it down here.
        for net in ["devnet", "mainnet", "mesa-mut"] {
            let (_, peers) = network_seeds(net).unwrap();
            for p in peers {
                p.parse::<Multiaddr>()
                    .unwrap_or_else(|e| panic!("{net} peer {p:?} is a valid multiaddr: {e}"));
            }
        }
    }

    #[test]
    fn new_state_prefilter() {
        // tag byte 0 at offset 8 = NewState (block).
        assert!(is_new_state_payload(&[0, 0, 0, 0, 0, 0, 0, 0, 0]));
        // a non-zero tag (snark/tx-pool diff) is not a block.
        assert!(!is_new_state_payload(&[0, 0, 0, 0, 0, 0, 0, 0, 1]));
        assert!(!is_new_state_payload(&[0, 0, 0, 0, 0, 0, 0, 0, 2]));
        // too short to carry a tag.
        assert!(!is_new_state_payload(&[0, 0, 0, 0]));
        assert!(!is_new_state_payload(&[]));
    }
}
