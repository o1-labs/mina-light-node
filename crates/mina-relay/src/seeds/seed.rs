use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};
use libp2p::swarm::ConnectionId;
use libp2p::{Multiaddr, PeerId};
use tokio::time::Instant;

use crate::peer_id_of;

/// The wait after the first failure.
const FIRST_WAIT: Duration = Duration::from_secs(5);

/// A connection that lasts this long was not refused: the seed is dialed again as soon as it
/// closes. A seed with no room for more peers takes a connection and closes it in seconds.
const ACCEPTED_AFTER: Duration = Duration::from_secs(60);

/// A seed, whether it is connected, and when to dial it next.
pub(super) struct Seed {
    address: Multiaddr,
    /// Who answers at the address: named by it, or else learned on connecting.
    peer: Option<PeerId>,
    /// The dial in progress.
    dialing: Option<ConnectionId>,
    connected_since: Option<Instant>,
    next_dial: Instant,
    waits: ExponentialBuilder,
    backoff: ExponentialBackoff,
}

impl Seed {
    /// A seed to dial at once. Waits after failures double up to `longest_wait`, and each is
    /// stretched at random, up to twice, so that nodes do not dial a seed in step.
    pub(super) fn new(address: Multiaddr, longest_wait: Duration) -> Self {
        let waits = ExponentialBuilder::new()
            .with_min_delay(FIRST_WAIT)
            .with_max_delay(longest_wait)
            .without_max_times()
            .with_jitter();
        Self {
            peer: peer_id_of(&address),
            address,
            dialing: None,
            connected_since: None,
            next_dial: Instant::now(),
            waits,
            backoff: waits.build(),
        }
    }

    pub(super) fn address(&self) -> &Multiaddr {
        &self.address
    }

    pub(super) fn is(&self, peer: &PeerId) -> bool {
        self.peer.as_ref() == Some(peer)
    }

    pub(super) fn is_dialing(&self, connection: ConnectionId) -> bool {
        self.dialing == Some(connection)
    }

    pub(super) fn is_due(&self) -> bool {
        self.connected_since.is_none() && self.dialing.is_none() && self.next_dial <= Instant::now()
    }

    /// How to dial the seed. If the address names the peer, only while nothing else in the
    /// node is connected to it or dialing it.
    pub(super) fn dial_opts(&self) -> DialOpts {
        let address = self.address.clone();
        match peer_id_of(&address) {
            Some(peer) => DialOpts::peer_id(peer)
                .condition(PeerCondition::DisconnectedAndNotDialing)
                .addresses(vec![address])
                .build(),
            None => address.into(),
        }
    }

    pub(super) fn dialing(&mut self, connection: ConnectionId) {
        self.dialing = Some(connection);
    }

    /// `peer`, which is this seed, is connected, whoever dialed it.
    pub(super) fn connected(&mut self, peer: PeerId, connection: ConnectionId) {
        self.peer = Some(peer);
        self.connected_since.get_or_insert_with(Instant::now);
        if self.is_dialing(connection) {
            self.dialing = None;
        }
    }

    /// The last connection to the seed closed.
    pub(super) fn disconnected(&mut self) {
        let accepted = self
            .connected_since
            .take()
            .is_some_and(|since| since.elapsed() >= ACCEPTED_AFTER);
        if accepted {
            self.backoff = self.waits.build();
            self.next_dial = Instant::now();
        } else {
            self.wait();
        }
    }

    /// The dial failed.
    pub(super) fn dial_failed(&mut self) {
        self.dialing = None;
        self.wait();
    }

    fn wait(&mut self) {
        // The waits have no last one, so there is always a next.
        let wait = self.backoff.next().unwrap_or_default();
        self.next_dial = Instant::now() + wait;
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::advance;

    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);
    const LONGEST_WAIT: Duration = Duration::from_secs(5 * 60);

    fn seed(longest_wait: Duration) -> (Seed, PeerId) {
        let peer = PeerId::random();
        let address = format!("/ip4/127.0.0.1/tcp/8302/p2p/{peer}");
        (Seed::new(address.parse().unwrap(), longest_wait), peer)
    }

    /// The seed takes a connection and closes it after `time`.
    async fn connect_for(seed: &mut Seed, peer: PeerId, time: Duration) {
        seed.connected(peer, ConnectionId::new_unchecked(1));
        advance(time).await;
        seed.disconnected();
    }

    /// How long until the seed is due, to the second.
    async fn time_until_due(seed: &Seed) -> Duration {
        let start = Instant::now();
        while !seed.is_due() {
            advance(Duration::from_secs(1)).await;
        }
        start.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn a_seed_is_due_until_it_is_dialed_or_connected() {
        let (mut seed, peer) = seed(LONGEST_WAIT);
        assert!(seed.is_due());
        let connection = ConnectionId::new_unchecked(7);
        seed.dialing(connection);
        assert!(!seed.is_due());
        seed.connected(peer, connection);
        assert!(!seed.is_due());
        advance(HOUR).await;
        assert!(!seed.is_due());
    }

    #[tokio::test(start_paused = true)]
    async fn a_seed_that_keeps_hanging_up_is_dialed_ever_more_rarely() {
        let (mut seed, peer) = seed(LONGEST_WAIT);
        let start = Instant::now();
        let mut dials = 0;
        while start.elapsed() < HOUR {
            time_until_due(&seed).await;
            connect_for(&mut seed, peer, Duration::from_secs(5)).await;
            dials += 1;
        }
        assert!((8..=20).contains(&dials), "dialed {dials} times in an hour");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_dial_is_followed_by_a_wait_up_to_the_longest() {
        let (mut seed, _) = seed(Duration::from_secs(15));
        for _ in 0..20 {
            seed.dial_failed();
            let wait = time_until_due(&seed).await.as_secs();
            assert!((5..=30).contains(&wait), "waited {wait} s");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_seed_that_accepted_the_node_is_dialed_again_at_once() {
        let (mut seed, peer) = seed(LONGEST_WAIT);
        for _ in 0..10 {
            seed.dial_failed();
        }
        connect_for(&mut seed, peer, ACCEPTED_AFTER).await;
        assert!(seed.is_due());
        // Its earlier failures are forgotten too.
        seed.dial_failed();
        assert!(time_until_due(&seed).await <= FIRST_WAIT * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn the_time_connected_counts_from_the_first_connection() {
        let (mut seed, peer) = seed(LONGEST_WAIT);
        seed.connected(peer, ConnectionId::new_unchecked(1));
        advance(ACCEPTED_AFTER).await;
        connect_for(&mut seed, peer, Duration::ZERO).await;
        assert!(seed.is_due());
    }
}
