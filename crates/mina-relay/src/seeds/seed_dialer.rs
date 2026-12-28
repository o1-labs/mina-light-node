use std::time::Duration;

use libp2p::swarm::{ConnectionId, DialError, NetworkBehaviour};
use libp2p::{Multiaddr, PeerId, Swarm};

use super::seed::Seed;

/// The longest wait for a seed of a public network, where many nodes share the seeds.
const LONGEST_WAIT: Duration = Duration::from_secs(5 * 60);

/// The longest wait for a peer the node depends on, as it has no others.
const LONGEST_WAIT_ONLY_PEERS: Duration = Duration::from_secs(15);

/// Dials the seeds, and dials each again while it is not connected. The node's loop tells it
/// of connections, and calls [`Self::dial_due`] often.
pub(crate) struct SeedDialer {
    seeds: Vec<Seed>,
}

impl SeedDialer {
    /// For seeds that are the way into a network, where the node goes on to find other peers.
    pub(crate) fn new(seeds: &[Multiaddr]) -> Self {
        Self::with_longest_wait(seeds, LONGEST_WAIT)
    }

    /// For seeds that are the only peers the node has.
    pub(crate) fn for_only_peers(seeds: &[Multiaddr]) -> Self {
        Self::with_longest_wait(seeds, LONGEST_WAIT_ONLY_PEERS)
    }

    fn with_longest_wait(seeds: &[Multiaddr], longest_wait: Duration) -> Self {
        let seed = |address: &Multiaddr| Seed::new(address.clone(), longest_wait);
        Self {
            seeds: seeds.iter().map(seed).collect(),
        }
    }

    /// Dial the seeds that are not connected and whose wait is over.
    pub(crate) fn dial_due<B: NetworkBehaviour>(&mut self, swarm: &mut Swarm<B>) {
        for seed in self.seeds.iter_mut().filter(|seed| seed.is_due()) {
            let opts = seed.dial_opts();
            let connection = opts.connection_id();
            match swarm.dial(opts) {
                Ok(()) => seed.dialing(connection),
                // Something else in the node is dialing it: see how that goes.
                Err(DialError::DialPeerConditionFalse(_)) => {}
                Err(e) => {
                    log::debug!("dial seed {}: {e}", seed.address());
                    seed.dial_failed();
                }
            }
        }
    }

    /// `connection` to `peer` was established.
    pub(crate) fn connected(&mut self, peer: PeerId, connection: ConnectionId) {
        for seed in &mut self.seeds {
            if seed.is(&peer) || seed.is_dialing(connection) {
                seed.connected(peer, connection);
            }
        }
    }

    /// A connection to `peer` closed, leaving it `remaining` others.
    pub(crate) fn disconnected(&mut self, peer: PeerId, remaining: u32) {
        if remaining > 0 {
            return;
        }
        for seed in self.seeds.iter_mut().filter(|seed| seed.is(&peer)) {
            seed.disconnected();
        }
    }

    /// The dial that was to become `connection` failed.
    pub(crate) fn dial_failed(&mut self, connection: ConnectionId) {
        for seed in &mut self.seeds {
            if seed.is_dialing(connection) {
                seed.dial_failed();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_seed_is_connected_until_its_last_connection_closes() {
        let peer = PeerId::random();
        let address = format!("/ip4/127.0.0.1/tcp/8302/p2p/{peer}");
        let mut dialer = SeedDialer::new(&[address.parse().unwrap()]);
        dialer.connected(peer, ConnectionId::new_unchecked(1));
        dialer.connected(peer, ConnectionId::new_unchecked(2));
        tokio::time::advance(LONGEST_WAIT).await;
        dialer.disconnected(peer, 1);
        assert!(!dialer.seeds[0].is_due());
        dialer.disconnected(peer, 0);
        assert!(dialer.seeds[0].is_due());
    }
}
