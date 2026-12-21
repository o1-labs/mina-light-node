//! Kademlia with private peers kept out of its routing table. Kademlia answers every
//! lookup from that table alone, so a peer that never enters it is never named.

use libp2p::kad::{self, store::MemoryStore};
use libp2p::{Multiaddr, PeerId};

use crate::{peer_id_of, PrivatePeers, KAD_PROTOCOL};

/// Mina's Kademlia settings. With private peers, Kademlia stops adding connected peers to
/// its table by itself, and [`admit_routable`] adds every one that is not private.
pub(crate) fn kad_config(private: &PrivatePeers) -> kad::Config {
    let mut cfg = kad::Config::default();
    cfg.set_protocol_names(vec![KAD_PROTOCOL]);
    if !private.is_empty() {
        cfg.set_kbucket_inserts(kad::BucketInserts::Manual);
    }
    cfg
}

/// Put the seeds in the routing table, except any that are private.
pub(crate) fn add_seeds(
    kad: &mut kad::Behaviour<MemoryStore>,
    seeds: &[Multiaddr],
    private: &PrivatePeers,
) {
    for addr in seeds {
        if let Some(pid) = peer_id_of(addr).filter(|pid| !private.contains(pid)) {
            kad.add_address(&pid, addr.clone());
        }
    }
}

/// Add a peer Kademlia reports as routable, unless it is private. Without private peers
/// Kademlia adds peers by itself, and this leaves the table alone, as before.
pub(crate) fn admit_routable(
    kad: &mut kad::Behaviour<MemoryStore>,
    private: &PrivatePeers,
    peer: PeerId,
    address: Multiaddr,
) {
    if !private.is_empty() && !private.contains(&peer) {
        kad.add_address(&peer, address);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use libp2p::futures::StreamExt;
    use libp2p::multiaddr::Protocol;
    use libp2p::swarm::SwarmEvent;
    use libp2p::Swarm;

    use super::*;
    use crate::{transport, PrivatePeer};

    type Kad = kad::Behaviour<MemoryStore>;

    /// A Kademlia node in server mode, so it answers and confirms the protocol to peers.
    fn kad_node(private: &PrivatePeers, dial: Option<Multiaddr>) -> Swarm<Kad> {
        let key = transport::generate_identity();
        let id = key.public().to_peer_id();
        let mut kad = Kad::with_config(id, MemoryStore::new(id), kad_config(private));
        kad.set_mode(Some(kad::Mode::Server));
        let listen: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
        transport::swarm(key, b"routing-test", [listen], dial, kad)
    }

    async fn listen_addr(node: &mut Swarm<Kad>) -> Multiaddr {
        loop {
            if let SwarmEvent::NewListenAddr { address, .. } = node.select_next_some().await {
                return address;
            }
        }
    }

    /// Whether the relay ends up with the block producer in its routing table. The relay
    /// dials the producer, as it would a private peer with an address, and the producer
    /// then asks the relay for peers, which confirms to the relay that it speaks Kademlia.
    async fn relay_routes_producer(private: impl FnOnce(PeerId) -> PrivatePeers) -> bool {
        let mut producer = kad_node(&PrivatePeers::default(), None);
        let producer_id = *producer.local_peer_id();
        let producer_addr = listen_addr(&mut producer)
            .await
            .with(Protocol::P2p(producer_id));
        let private = private(producer_id);
        let mut relay = kad_node(&private, Some(producer_addr));
        let relay_id = *relay.local_peer_id();

        let deadline = tokio::time::sleep(Duration::from_secs(20));
        tokio::pin!(deadline);
        let mut asked = false;
        loop {
            tokio::select! {
                _ = &mut deadline => panic!("the relay never reported the producer"),
                event = producer.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } = event {
                        if peer_id == relay_id && !asked {
                            let kad = producer.behaviour_mut();
                            kad.add_address(&relay_id, endpoint.get_remote_address().clone());
                            kad.get_closest_peers(PeerId::random());
                            asked = true;
                        }
                    }
                }
                event = relay.select_next_some() => match event {
                    SwarmEvent::Behaviour(kad::Event::RoutablePeer { peer, address })
                        if peer == producer_id =>
                    {
                        admit_routable(relay.behaviour_mut(), &private, peer, address);
                        break;
                    }
                    SwarmEvent::Behaviour(kad::Event::RoutingUpdated { peer, .. })
                        if peer == producer_id => break,
                    _ => {}
                },
            }
        }
        let routed = relay
            .behaviour_mut()
            .kbuckets()
            .any(|bucket| bucket.iter().any(|e| *e.node.key.preimage() == producer_id));
        routed
    }

    fn only(id: PeerId) -> PrivatePeers {
        PrivatePeers::new(vec![PrivatePeer { id, addr: None }])
    }

    #[test]
    fn a_private_seed_stays_out_of_the_routing_table() {
        let (public, private) = (PeerId::random(), PeerId::random());
        let seed = |id| format!("/ip4/10.0.0.1/tcp/8302/p2p/{id}").parse().unwrap();
        let me = PeerId::random();
        let mut kad = Kad::with_config(me, MemoryStore::new(me), kad_config(&only(private)));
        add_seeds(&mut kad, &[seed(public), seed(private)], &only(private));
        let routed: Vec<PeerId> = kad
            .kbuckets()
            .flat_map(|bucket| {
                bucket
                    .iter()
                    .map(|e| *e.node.key.preimage())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(routed, vec![public]);
    }

    #[tokio::test]
    async fn a_private_peer_stays_out_of_the_routing_table() {
        assert!(!relay_routes_producer(only).await);
    }

    #[tokio::test]
    async fn other_peers_still_enter_the_routing_table() {
        assert!(relay_routes_producer(|_| only(PeerId::random())).await);
    }

    #[tokio::test]
    async fn without_private_peers_kademlia_fills_the_table_itself() {
        assert!(relay_routes_producer(|_| PrivatePeers::default()).await);
    }
}
