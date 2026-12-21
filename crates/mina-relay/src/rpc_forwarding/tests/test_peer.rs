use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use libp2p::futures::{AsyncReadExt, AsyncWriteExt, StreamExt};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::SwarmEvent;
use libp2p::{Multiaddr, PeerId, Stream};
use tokio::sync::{mpsc, oneshot, watch};

use super::{PeerEvent, StreamPeer, CHAIN};
use crate::transport;

enum Command {
    Open(PeerId, oneshot::Sender<Option<Stream>>),
    Dial(Multiaddr),
}

/// A peer on localhost that opens RPC streams on request and, if it accepts them, answers
/// each with `<name>: <query>`, recording who opened it.
pub(super) struct TestPeer {
    pub(super) id: PeerId,
    pub(super) addr: Multiaddr,
    commands: mpsc::UnboundedSender<Command>,
    connected: watch::Receiver<HashSet<PeerId>>,
    accept: Arc<AtomicBool>,
    /// Who opened each stream it answered, in order.
    pub(super) callers: mpsc::UnboundedReceiver<PeerId>,
}

impl TestPeer {
    pub(super) async fn start(name: &'static str, accept: bool) -> Self {
        let key = transport::generate_identity();
        let id = key.public().to_peer_id();
        let accept = Arc::new(AtomicBool::new(accept));
        let behaviour = StreamPeer {
            accept: Arc::clone(&accept),
            actions: VecDeque::new(),
        };
        let listen: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
        let pnet = format!("/coda/0.0.1/{CHAIN}");
        let mut swarm = transport::swarm(key, pnet.as_bytes(), [listen], [], behaviour);
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address.with(Protocol::P2p(id));
            }
        };
        let (commands, mut command_rx) = mpsc::unbounded_channel();
        let (connected_tx, connected) = watch::channel(HashSet::new());
        let (callers_tx, callers) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut pending: HashMap<u64, oneshot::Sender<Option<Stream>>> = HashMap::new();
            for next_id in 0.. {
                tokio::select! {
                    command = command_rx.recv() => match command {
                        Some(Command::Open(peer, reply)) => {
                            swarm.behaviour_mut().open(peer, next_id);
                            pending.insert(next_id, reply);
                        }
                        Some(Command::Dial(addr)) => { let _ = swarm.dial(addr); }
                        None => break,
                    },
                    event = swarm.select_next_some() => match event {
                        SwarmEvent::Behaviour((caller, PeerEvent::Accepted(stream))) => {
                            let _ = callers_tx.send(caller);
                            tokio::spawn(answer(name, stream));
                        }
                        SwarmEvent::Behaviour((_, PeerEvent::Opened(id, stream))) => {
                            if let Some(reply) = pending.remove(&id) { let _ = reply.send(Some(stream)); }
                        }
                        SwarmEvent::Behaviour((_, PeerEvent::Refused(id))) => {
                            if let Some(reply) = pending.remove(&id) { let _ = reply.send(None); }
                        }
                        SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                            connected_tx.send_modify(|c| { c.insert(peer_id); });
                        }
                        SwarmEvent::ConnectionClosed { peer_id, num_established: 0, .. } => {
                            connected_tx.send_modify(|c| { c.remove(&peer_id); });
                        }
                        _ => {}
                    },
                }
            }
        });
        Self {
            id,
            addr,
            commands,
            connected,
            accept,
            callers,
        }
    }

    /// Take RPC streams from now on, or refuse them.
    pub(super) fn accept(&self, accept: bool) {
        self.accept.store(accept, Ordering::SeqCst);
    }

    pub(super) fn dial(&self, addr: Multiaddr) {
        let _ = self.commands.send(Command::Dial(addr));
    }

    /// Wait until connected to `peer`.
    pub(super) async fn connected_to(&mut self, peer: PeerId) {
        tokio::time::timeout(
            Duration::from_secs(20),
            self.connected.wait_for(|c| c.contains(&peer)),
        )
        .await
        .expect("never connected")
        .unwrap();
    }

    /// Open an RPC stream to `peer`: `None` if it refuses.
    pub(super) async fn open(&self, peer: PeerId) -> Option<Stream> {
        let (reply, answer) = oneshot::channel();
        let _ = self.commands.send(Command::Open(peer, reply));
        tokio::time::timeout(Duration::from_secs(20), answer)
            .await
            .expect("no answer to opening a stream")
            .unwrap()
    }

    /// Send `query` over a new RPC stream to `peer`, close it for writing, and read the
    /// answer to its end.
    pub(super) async fn call(&self, peer: PeerId, query: &str) -> Vec<u8> {
        let mut stream = self.open(peer).await.expect("the relay refused the stream");
        let exchange = async {
            stream.write_all(query.as_bytes()).await?;
            stream.close().await?;
            let mut answer = Vec::new();
            stream.read_to_end(&mut answer).await.map(|_| answer)
        };
        match tokio::time::timeout(Duration::from_secs(20), exchange).await {
            Ok(Ok(answer)) => answer,
            // A stream dropped on the far side can end in a reset: no answer.
            Ok(Err(_)) => Vec::new(),
            Err(_) => panic!("the call to {peer} never ended"),
        }
    }
}

/// Read the query to its end, then answer it and close the stream.
async fn answer(name: &str, mut stream: Stream) -> std::io::Result<()> {
    let mut query = Vec::new();
    stream.read_to_end(&mut query).await?;
    let answer = format!("{name}: {}", String::from_utf8_lossy(&query));
    stream.write_all(answer.as_bytes()).await?;
    stream.close().await
}
