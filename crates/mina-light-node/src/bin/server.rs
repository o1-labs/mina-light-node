//! HTTP surface for the trustless light node — the read / submit / mempool API a
//! Rosetta adapter (MinaMesh) or a client-side integrity monitor consumes.
//!
//! A background gossip task verifies every block before it can become the tip
//! (`mina-verify` trust gate) and taps the tx-pool into a best-effort mempool view.
//! The HTTP handlers serve from that state; `/account` Merkle-proves balance/nonce
//! against the verified tip's epoch-ledger root, and `/submit` broadcasts a signed tx
//! to gossip. The light node holds no keys and trusts no peer.
//!
//! Endpoints:
//!   GET  /health, /healthz            — liveness (always 200 while up) + sync freshness
//!   GET  /ready                       — readiness: 503 until a fresh verified tip exists
//!   GET  /metrics                     — Prometheus metrics (OpenMetrics text); on
//!                                       LIGHT_NODE_METRICS_ADDR instead when set
//!   GET  /tip                         — verified best tip {height, state_hash, epoch_ledger_hash, fresh}
//!   GET  /account?pubkey=&index=      — trustless balance/nonce (by public key via the
//!                                       swept index map, or an explicit index hint)
//!   GET  /mempool?page=&limit=        — best-effort pending txs, decoded + paginated (untrusted)
//!   POST /submit  {"tx_hex":"…"}      — broadcast a signed user command to gossip
//!
//! Env: MINA_NETWORK (devnet|mainnet), LIGHT_NODE_HTTP_ADDR (default 127.0.0.1:8645),
//!      LIGHT_NODE_METRICS_ADDR (optional: serve /metrics alone there, not on the API),
//!      MINA_VK_JSON (optional, for networks without an embedded VK),
//!      LIGHT_NODE_PEERS (optional comma-separated multiaddrs — override the seed peers,
//!      e.g. to pin a static-peer spoke to a relay fleet; see LIGHT_NODE_STATIC_PEERS).
//!
//! Trust beyond the proof, all off unless set: `mina_light_node::trust::config` documents
//! LIGHT_NODE_CHECKPOINT and LIGHT_NODE_ANCHOR_FILE (anchoring), and
//! LIGHT_NODE_CROSS_CHECK_URLS and LIGHT_NODE_CROSS_CHECK_SECS (cross-checking, which needs
//! anchoring).
//!
//! Relaying for a hidden block producer: LIGHT_NODE_P2P_KEY keeps the peer ID across
//! restarts and LIGHT_NODE_PRIVATE_PEERS names the producer, which this node then never
//! names to others. `mina_light_node::relay` documents both.

// jemalloc returns freed memory to the OS far better than glibc malloc, whose per-thread
// arenas retain the verifier's large transient allocations and ratchet RSS to a high
// plateau (see workspace Cargo.toml).
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use mina_light_node::logging::{self, LogConfig};
use mina_light_node::metric::{
    self, Metric, MetricsConfig, MetricsEndpoint, RuntimeCollector, SnapshotCollector,
    VerifyMetrics,
};
use mina_light_node::relay::RelayConfig;
use mina_light_node::trust::config::{ANCHOR_FILE_VAR, CHECKPOINT_VAR};
use mina_light_node::trust::cross_check::{CrossCheckReport, CrossChecker, LatestReport};
use mina_light_node::trust::{
    AnchorConfig, AnchorGate, AnchoringStatus, ConfigError, CrossCheckConfig,
};
use mina_light_node::{index_map, sweep_index_map};
use mina_p2p_messages::binprot::BinProtRead;
use mina_p2p_messages::v2::{
    MinaBaseSignedCommandPayloadBodyStableV2, MinaBaseStakeDelegationStableV2,
    MinaBaseUserCommandStableV2,
};
use mina_relay::broadcast::broadcast_tx;
use mina_relay::mempool::MempoolView;
use mina_relay::{
    network_seeds, rpc_net, subscribe_gossip_with, Multiaddr, P2pRegistry, PeerId, RelayOptions,
};
use mina_verify::mesa::AnswerSyncLedgerQueryV5;
use mina_verify::{
    header_from_gossip_payload, header_from_precomputed, staking_epoch_ledger_hash,
    sync_ledger_queries, verify_account_at_root, BlockHeader, ChainMonitor, Ingest, Verifier,
    VerifierError, LEDGER_DEPTH,
};
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};

/// The latest proof-verified tip and the data derived from it.
#[derive(Clone)]
struct TipInfo {
    /// The verified block **header** — enough for every read we serve (`/status`
    /// consensus fields, `/account` epoch-ledger root). Header-only so the gossip and
    /// precomputed-block tip sources produce the same shape (`header_from_precomputed`
    /// yields a header, not a full block).
    header: BlockHeader,
    height: u32,
    state_hash: String,
}

/// A `addr-hash → leaf-index` map (keyed by [`index_map::addr_key`]). Mina indices are
/// permanent + append-only, so this is monotonic across ledgers: loaded from a baked
/// `.bin` and/or built by sweeping, then only the appended tail is re-swept. `covered`
/// is the number of leaves already mapped. An untrusted hint — `/account` re-proves
/// every read against the verified root.
struct IndexCache {
    covered: u64,
    map: HashMap<[u8; 16], u64>,
}

struct AppState {
    network: String,
    chain_id: &'static str,
    peers: &'static [&'static str],
    started: Instant,
    tip: RwLock<Option<TipInfo>>,
    mempool: Mutex<MempoolView>,
    index: RwLock<Option<IndexCache>>,
    verified: AtomicU64,
    rejected: AtomicU64,
    /// Gossiped blocks whose header could not be decoded. Should stay 0: a non-zero count
    /// means the node is blind to some of the chain.
    undecodable: AtomicU64,
    /// Reorgs (the new tip won fork-choice over a competing branch) and non-winning
    /// competing forks seen — finality/safety signals for the integrity monitor.
    reorgs: AtomicU64,
    forks: AtomicU64,
    /// Connected peer count (live) and peers banned for relaying invalid-proof blocks.
    peer_count: AtomicU64,
    banned: AtomicU64,
    /// Times the gossip task was restarted after the swarm stream ended — a supervised
    /// gossip loop, so the mempool tap + block feed don't silently die. Non-zero means
    /// the p2p connection has dropped at least once.
    gossip_restarts: AtomicU64,
    /// Unix seconds of the last successful verification (0 = none yet) — sync freshness.
    last_verified_unix: AtomicU64,
    /// A tip older than this many seconds is considered stale — `/ready` fails and
    /// `/tip` flags it. Set from `LIGHT_NODE_STALE_SECS` (default 900).
    stale_secs: u64,
    /// Adopts a gossiped tip only once it links by hash to the anchor (gossip mode; the
    /// precomputed-block source is not anchored). `None` when anchoring is off.
    anchor: Option<AnchorGate>,
    /// The latest comparison with other nodes (`LIGHT_NODE_CROSS_CHECK_URLS`).
    cross_check: LatestReport,
}

/// Compare the anchored chain with other nodes in the background.
fn spawn_cross_check(state: Arc<AppState>, config: CrossCheckConfig) {
    tokio::spawn(async move {
        CrossChecker::new(config)
            .run(
                || state.anchor.as_ref().and_then(AnchorGate::block_to_compare),
                |report| state.cross_check.publish(report),
            )
            .await
    });
}

/// Exit on a configuration value the node cannot use.
fn exit_on_config_error(e: impl std::fmt::Display) -> ! {
    eprintln!("error: {e}");
    std::process::exit(2);
}

/// Freshness of the verified tip — the signal `/ready` gates traffic on and `/tip`
/// reports.
#[derive(Default)]
struct Freshness {
    /// Seconds since the last successful verification; `None` before the first one.
    seconds_since_verified: Option<u64>,
    /// True only when a verification has happened and it is within `stale_secs`.
    is_fresh: bool,
}

/// Pure core of [`freshness`] with the clock injected, so it is deterministically
/// testable. `last_verified_unix == 0` means "no verification yet".
fn freshness_at(now: u64, last_verified_unix: u64, stale_secs: u64) -> Freshness {
    if last_verified_unix == 0 {
        // No verification yet: seconds_since_verified None + is_fresh false.
        return Freshness::default();
    }
    let since = now.saturating_sub(last_verified_unix);
    Freshness {
        seconds_since_verified: Some(since),
        is_fresh: since <= stale_secs,
    }
}

fn freshness(state: &AppState) -> Freshness {
    freshness_at(
        now_unix(),
        state.last_verified_unix.load(Ordering::Relaxed),
        state.stale_secs,
    )
}

/// Build the network verifier — from `MINA_VK_JSON` (a caller-supplied verifier-index,
/// for networks without an embedded VK) if set, else the embedded VK for `network`.
fn build_verifier(network: &str) -> Result<Verifier, String> {
    match std::env::var("MINA_VK_JSON") {
        Ok(path) => {
            let json = std::fs::read_to_string(&path)
                .map_err(|e| format!("read MINA_VK_JSON {path}: {e}"))?;
            Verifier::with_index_json(&json).map_err(|e| e.to_string())
        }
        Err(_) => Verifier::for_network(network).map_err(|e| e.to_string()),
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Parse a `LIGHT_NODE_PEERS` value into a peer list, or `None` to fall back to the
/// network's default seeds. Comma-separated; each entry trimmed; blank entries dropped;
/// an all-blank value yields `None`. Multiaddr validity is checked later at dial time.
fn parse_peer_override(raw: &str) -> Option<Vec<String>> {
    let list: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(String::from)
        .collect();
    (!list.is_empty()).then_some(list)
}

/// Adopt `info` as the tip if it's strictly newer than the current one. Used by the
/// precomputed-block source (the gossip worker adopts via fork-choice instead).
fn adopt_tip(state: &Arc<AppState>, info: TipInfo) {
    let mut tip = state.tip.write().unwrap();
    if tip.as_ref().map(|t| info.height > t.height).unwrap_or(true) {
        log::info!("verified tip h{}", info.height);
        *tip = Some(info);
    }
}

/// Parse the **height** out of a precomputed-block filename stem
/// `<net>-<height>-<state_hash>`. The height is the second-to-last '-' segment (parse
/// from the right, since the net prefix may itself contain '-', e.g. `mesa-mut`). Only
/// the height is read — it's the cheap selection key that avoids decoding every file; the
/// trusted state hash comes from verifying the block, not the (untrusted) filename.
fn parse_precomputed_height(stem: &str) -> Option<u32> {
    let (rest, _state_hash) = stem.rsplit_once('-')?;
    let (_net, height) = rest.rsplit_once('-')?;
    height.parse().ok()
}

/// The highest-numbered precomputed block in `dir`, as `(height, path)`. Files are named
/// `<net>-<height>-<state_hash>.json` (the indexer's layout).
fn latest_precomputed(dir: &str, skip: &HashSet<u32>) -> Option<(u32, std::path::PathBuf)> {
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let path = e.path();
            let stem = path.file_name()?.to_str()?.strip_suffix(".json")?;
            let height = parse_precomputed_height(stem)?;
            (!skip.contains(&height)).then_some((height, path))
        })
        .max_by_key(|(h, _)| *h)
}

/// Poll the indexer's precomputed-block dir; verify each new tip's header proof (the
/// trust gate) and adopt it. Reuses the indexer's already-downloaded blocks — no p2p
/// block bootstrap. The staged-ledger diff is ignored; only the proof-bearing header is
/// read (`header_from_precomputed`), so a header is all we adopt (see [`TipInfo`]).
fn precomputed_block_loop(verifier: &Verifier, state: &Arc<AppState>, dir: &str) {
    log::info!("tip source: precomputed blocks in {dir} (verify-before-adopt)");
    let mut last = 0u32;
    loop {
        // Adopt the highest *usable* block each cycle, skipping any that fail to read,
        // decode, or verify — so one bad top file (partial write, corrupt encoding) can't
        // wedge tip adoption; we fall back to the highest good block below it. `skip`
        // resets per cycle so a transiently-bad file (mid-write) is retried next time.
        let mut skip: HashSet<u32> = HashSet::new();
        while let Some((height, path)) = latest_precomputed(dir, &skip) {
            if height <= last {
                break;
            }
            match std::fs::read_to_string(&path).map(|j| header_from_precomputed(&j)) {
                // `verify_and_extract` is the trust gate: it verifies the proof AND returns
                // the block's proof-backed facts (height + the state hash computed from the
                // header via `try_hash`, not the untrusted filename).
                Ok(Ok(header)) => match verifier.verify_and_extract(&header) {
                    Ok(vb) => {
                        state.verified.fetch_add(1, Ordering::Relaxed);
                        state
                            .last_verified_unix
                            .store(now_unix(), Ordering::Relaxed);
                        adopt_tip(
                            state,
                            TipInfo {
                                height: vb.height,
                                state_hash: vb.state_hash.to_string(),
                                header,
                            },
                        );
                        last = height;
                    }
                    Err(VerifierError::ProofInvalid) => {
                        state.rejected.fetch_add(1, Ordering::Relaxed);
                        log::warn!(
                            "precomputed block h{height} failed proof verification — skipped"
                        );
                        skip.insert(height);
                    }
                    Err(e) => {
                        log::warn!("precomputed block h{height} malformed: {e:?} — skipped");
                        skip.insert(height);
                    }
                },
                Ok(Err(e)) => {
                    log::warn!("decode precomputed block h{height}: {e}");
                    skip.insert(height);
                }
                Err(e) => {
                    log::warn!("read precomputed block h{height}: {e}");
                    skip.insert(height);
                }
            }
        }
        std::thread::sleep(Duration::from_secs(15));
    }
}

#[tokio::main]
async fn main() {
    let p2p_metrics = P2pRegistry::default();
    let relay = RelayConfig::from_env()
        .and_then(RelayConfig::into_options)
        .map(|relay| RelayOptions {
            p2p_metrics: Some(p2p_metrics.clone()),
            ..relay
        })
        .unwrap_or_else(|e| exit_on_config_error(e));
    let log_config = LogConfig::from_env().unwrap_or_else(|e| exit_on_config_error(e));
    logging::init(&relay.private_peers, log_config);
    let network = std::env::var("MINA_NETWORK").unwrap_or_else(|_| "devnet".into());
    let (chain_id, seed_peers) =
        network_seeds(&network).unwrap_or_else(|| panic!("unknown MINA_NETWORK {network:?}"));

    // Peer set: the network's published seeds by default, or an explicit override via
    // `LIGHT_NODE_PEERS` (comma-separated multiaddrs). The override keeps the network's
    // chain_id — it just changes *who* we dial. Paired with `LIGHT_NODE_STATIC_PEERS=1`
    // this pins the node to a chosen relay fleet (a wallet/exchange spoke) and never
    // dials the public seeds. Leaked to `'static` once at startup so the whole peer
    // plumbing (gossip, sync-ledger reads, broadcast) stays borrow-free.
    let peers: &'static [&'static str] = match std::env::var("LIGHT_NODE_PEERS")
        .ok()
        .and_then(|s| parse_peer_override(&s))
    {
        Some(list) => {
            log::info!(
                "LIGHT_NODE_PEERS override: {} configured peer(s)",
                list.len()
            );
            let leaked: Vec<&'static str> = list
                .into_iter()
                .map(|p| &*Box::leak(p.into_boxed_str()))
                .collect();
            Box::leak(leaked.into_boxed_slice())
        }
        None => seed_peers,
    };
    let addr: SocketAddr = std::env::var("LIGHT_NODE_HTTP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8645".into())
        .parse()
        .expect("LIGHT_NODE_HTTP_ADDR");
    let anchor = AnchorConfig::from_env()
        .and_then(|config| {
            config
                .map(|config| AnchorGate::open(config, chain_id, peers))
                .transpose()
        })
        .unwrap_or_else(|e| exit_on_config_error(e));
    if !relay.private_peers.is_empty() {
        let count = relay.private_peers.iter().count();
        log::info!("relaying for {count} private peer(s), which this node never names");
    }
    if anchor.is_none() {
        log::info!("anchoring off: set {CHECKPOINT_VAR} or {ANCHOR_FILE_VAR} to adopt only tips linked to a trusted anchor");
    }
    let cross_check = CrossCheckConfig::from_env().unwrap_or_else(|e| exit_on_config_error(e));
    let metrics_config = MetricsConfig::from_env().unwrap_or_else(|e| exit_on_config_error(e));
    if cross_check.is_some() && anchor.is_none() {
        exit_on_config_error(ConfigError::CrossCheckWithoutAnchoring);
    }

    let state = Arc::new(AppState {
        network: network.clone(),
        chain_id,
        peers,
        started: Instant::now(),
        tip: RwLock::new(None),
        mempool: Mutex::new(MempoolView::new(4096, Duration::from_secs(600))),
        index: RwLock::new(None),
        verified: AtomicU64::new(0),
        rejected: AtomicU64::new(0),
        undecodable: AtomicU64::new(0),
        reorgs: AtomicU64::new(0),
        forks: AtomicU64::new(0),
        peer_count: AtomicU64::new(0),
        banned: AtomicU64::new(0),
        gossip_restarts: AtomicU64::new(0),
        last_verified_unix: AtomicU64::new(0),
        stale_secs: std::env::var("LIGHT_NODE_STALE_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(900),
        anchor,
        cross_check: LatestReport::default(),
    });

    // Baked map: if LIGHT_NODE_INDEX_MAP points at a .bin (built by `mapgen`), load it so
    // `/account?pubkey=` works immediately — no cold-start sweep. The background sweep
    // then only fills the appended tail.
    if let Ok(path) = std::env::var("LIGHT_NODE_INDEX_MAP") {
        match std::fs::read(&path) {
            // An empty/placeholder file = no baked map (the image ships one so the COPY
            // always succeeds); fall through to sweeping.
            Ok(blob) if blob.len() < 8 => {
                log::info!("LIGHT_NODE_INDEX_MAP {path} is empty; will sweep instead")
            }
            Ok(blob) => {
                let covered = index_map::covered(&blob);
                let map: HashMap<[u8; 16], u64> = index_map::load(&blob).into_iter().collect();
                eprintln!(
                    "loaded baked index map {path}: {} keys, covered {covered}",
                    map.len()
                );
                *state.index.write().unwrap() = Some(IndexCache { covered, map });
            }
            Err(e) => log::warn!("LIGHT_NODE_INDEX_MAP {path}: {e}; will sweep instead"),
        }
    }

    // Tip source. Two modes, both gated by the same proof trust check:
    //   - LIGHT_NODE_BLOCKS_DIR set: poll the indexer's precomputed-block dir (reuse its
    //     already-downloaded data — no p2p block bootstrap). Robust where gossip is
    //     unreliable (e.g. mesa-mut). The gossip task then taps the mempool only.
    //   - else: the p2p gossip block stream (verified by the worker thread below).
    let blocks_dir = std::env::var("LIGHT_NODE_BLOCKS_DIR").ok();
    let use_gossip_blocks = blocks_dir.is_none();
    if let Some(dir) = blocks_dir {
        let net = network.clone();
        let state = state.clone();
        std::thread::spawn(move || {
            let verifier = match build_verifier(&net) {
                Ok(v) => v,
                Err(e) => {
                    log::error!("fatal: cannot build verifier for {net:?}: {e}");
                    std::process::exit(1);
                }
            };
            precomputed_block_loop(&verifier, &state, &dir);
        });
    }

    // Verify-before-tip worker thread (multi-second crypto, off the async runtime). Each
    // block carries the peer that relayed it, so the worker can ban repeat offenders.
    //
    // BOUNDED queue: block verification (seconds) is slower than gossip ingest, and block
    // payloads are large. An unbounded channel would let a gossip burst grow without limit
    // until OOM. We cap the backlog and drop newest-on-full — gossip re-delivers blocks, so
    // a dropped one re-arrives once the worker drains, and the canonical tip is still
    // verified within a slot. `BLOCK_QUEUE` covers a healthy fork set per slot with margin.
    const BLOCK_QUEUE: usize = 256;
    let (block_tx, block_rx) = mpsc::sync_channel::<(PeerId, Vec<u8>)>(BLOCK_QUEUE);
    let verify_metrics = VerifyMetrics::default();
    // Reactive verification: the worker asks the gossip loop to disconnect+blocklist a
    // peer once it relays too many invalid-proof blocks. The sender lives behind a holder
    // so the supervised gossip loop can swap in a fresh receiver on each restart while the
    // worker keeps a stable handle. The first (throwaway) receiver is dropped immediately;
    // the gossip loop installs the live one before it starts.
    let ban_holder: Arc<Mutex<tokio::sync::mpsc::UnboundedSender<PeerId>>> = {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<PeerId>();
        Arc::new(Mutex::new(tx))
    };
    {
        let net = network.clone();
        let state = state.clone();
        let ban_holder = ban_holder.clone();
        let verify_metrics = verify_metrics.clone();
        // The worker is a plain thread; it reaches the runtime for ancestry proofs.
        let rt = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            // Fail loud if we can't build a verifier — a light *node* that can't verify
            // is just an untrusted relay. (Without this the thread would die and the
            // process would stay "healthy" while verifying nothing — audit finding S2.)
            let verifier = match build_verifier(&net) {
                Ok(v) => v,
                Err(e) => {
                    log::error!("fatal: cannot build verifier for {net:?}: {e}");
                    std::process::exit(1);
                }
            };
            // Fork-choice-aware tip tracking: classify each verified tip (extend / reorg /
            // fork / behind) instead of a naive height compare, so reorgs are detected.
            let mut monitor = ChainMonitor::new(512);
            // Invalid-proof strikes per relaying peer; ban after BAN_THRESHOLD (a few, not
            // one — an honest peer may relay a block it hadn't fully validated).
            const BAN_THRESHOLD: u32 = 3;
            let mut strikes: HashMap<PeerId, u32> = HashMap::new();
            while let Ok((src, payload)) = block_rx.recv() {
                verify_metrics.dequeued();
                // The header alone: it is all the proof covers, and a body with a zkApp
                // command is in a layout the message types cannot decode.
                let header = match header_from_gossip_payload(&payload) {
                    Ok(h) => h,
                    Err(e) => {
                        state.undecodable.fetch_add(1, Ordering::Relaxed);
                        log::warn!("undecodable block from {src} (skipped): {e}");
                        continue;
                    }
                };
                // Trust gate: only a proof-verified block can become the tip.
                let checking = Instant::now();
                let verified = verifier.verify_tip(header);
                verify_metrics.checked(checking.elapsed());
                match verified {
                    Ok(Some(t)) => {
                        state.verified.fetch_add(1, Ordering::Relaxed);
                        // Second gate, when anchoring is on: the tip must link by hash to
                        // the anchor. That does not rest on the proof, so a forged history
                        // stops here.
                        let anchor = state.anchor.as_ref();
                        if anchor.is_some_and(|anchor| anchor.admit(&rt, &t).is_err()) {
                            continue;
                        }
                        state
                            .last_verified_unix
                            .store(now_unix(), Ordering::Relaxed);
                        let stamped = &t.header().protocol_state.body.blockchain_state.timestamp;
                        verify_metrics.verified(stamped.0 .0.as_u64(), SystemTime::now());
                        let height = t.height();
                        let outcome = monitor.ingest(&t);
                        match &outcome {
                            Ingest::Reorg {
                                depth,
                                common_ancestor,
                                ..
                            } => {
                                state.reorgs.fetch_add(1, Ordering::Relaxed);
                                log::warn!(
                                    "REORG to h{height} (rolled back {}, diverged at {})",
                                    depth.map_or("?".into(), |d| d.to_string()),
                                    common_ancestor.as_deref().unwrap_or("<unknown>"),
                                );
                            }
                            Ingest::Fork { common_ancestor } => {
                                state.forks.fetch_add(1, Ordering::Relaxed);
                                log::warn!(
                                    "competing FORK at h{height} (diverged at {})",
                                    common_ancestor.as_deref().unwrap_or("<unknown>"),
                                );
                            }
                            _ => {}
                        }
                        // Adopt the new best only when fork-choice says so.
                        if matches!(
                            outcome,
                            Ingest::Genesis | Ingest::Extend { .. } | Ingest::Reorg { .. }
                        ) {
                            log::info!("verified tip h{height}");
                            *state.tip.write().unwrap() = Some(TipInfo {
                                state_hash: t.state_hash().to_string(),
                                header: t.header().clone(),
                                height,
                            });
                            if let Some(anchor) = &state.anchor {
                                anchor.advance(t.state_hash());
                            }
                        }
                    }
                    Ok(None) => {
                        state.rejected.fetch_add(1, Ordering::Relaxed);
                        let n = strikes.entry(src).and_modify(|n| *n += 1).or_insert(1);
                        log::warn!("rejected invalid block proof from {src} (strike {n})");
                        if *n == BAN_THRESHOLD {
                            state.banned.fetch_add(1, Ordering::Relaxed);
                            // Send via the current gossip receiver (dropped if gossip is
                            // mid-restart — a ban during a p2p outage is moot anyway).
                            let _ = ban_holder.lock().unwrap().send(src);
                        }
                    }
                    Err(e) => {
                        state.undecodable.fetch_add(1, Ordering::Relaxed);
                        log::warn!("malformed block from {src} (skipped): {e:?}");
                    }
                }
            }
        });
    }

    // Inbound p2p: listen so other nodes can dial us (be a real relay, not dial-only).
    // `LIGHT_NODE_P2P_ADDR` (default `/ip4/0.0.0.0/tcp/8302`, the standard Mina p2p port);
    // set it empty to stay dial-only. Multiple nodes on one host need distinct ports.
    let listen: Option<Multiaddr> = match std::env::var("LIGHT_NODE_P2P_ADDR") {
        Ok(s) if s.trim().is_empty() => None,
        Ok(s) => Some(s.parse().expect("LIGHT_NODE_P2P_ADDR is a valid multiaddr")),
        Err(_) => Some(
            "/ip4/0.0.0.0/tcp/8302"
                .parse()
                .expect("default p2p multiaddr"),
        ),
    };

    // Peer mode. Default: DHT discovery (reach the wider network — best liveness/eclipse
    // resistance). `LIGHT_NODE_STATIC_PEERS=1` pins the node to its configured seeds only
    // (no discovery, no auto-ban) — for a wallet/exchange hooking up to a trusted relay
    // fleet: predictable topology + fixed egress. Safety is unchanged (blocks are still
    // proof-verified); only network-liveness is delegated to the configured peers.
    let discover = !matches!(
        std::env::var("LIGHT_NODE_STATIC_PEERS").as_deref(),
        Ok("1") | Ok("true") | Ok("yes")
    );

    // Gossip task: feed blocks to the verifier, tap tx-pool into the mempool view.
    // SUPERVISED: `subscribe_gossip` (deadline None) only returns if the swarm stream
    // ends. Without a restart loop the task would exit silently and the mempool tap +
    // block feed would freeze while the process stayed "healthy". Restart with a short
    // backoff, resetting peer_count and counting restarts.
    {
        let state = state.clone();
        let ban_holder = ban_holder.clone();
        let verify_metrics = verify_metrics.clone();
        tokio::spawn(async move {
            const RESTART_BACKOFF: Duration = Duration::from_secs(5);
            loop {
                // Fresh ban channel each run; the worker sends via `ban_holder`.
                let (ban_tx, ban_rx) = tokio::sync::mpsc::unbounded_channel::<PeerId>();
                *ban_holder.lock().unwrap() = ban_tx;
                let listen = listen.clone();
                let block_tx = block_tx.clone();
                let verify_metrics = verify_metrics.clone();
                let msg_state = state.clone();
                let tick_state = state.clone();
                subscribe_gossip_with(
                    relay.clone(),
                    chain_id,
                    peers,
                    listen,
                    discover,
                    None,
                    move |src, payload| {
                        match payload.get(8) {
                            Some(0) if use_gossip_blocks => {
                                // Non-blocking: never stall the gossip/async runtime on a
                                // full queue. Drop-newest on backlog — gossip re-delivers.
                                verify_metrics.queued();
                                if let Err(mpsc::TrySendError::Full(_)) =
                                    block_tx.try_send((src, payload.to_vec()))
                                {
                                    verify_metrics.dropped();
                                    log::warn!("verify queue full ({BLOCK_QUEUE}); dropped a block (gossip will re-deliver)");
                                }
                            }
                            Some(2) => {
                                msg_state.mempool.lock().unwrap().ingest_gossip(payload);
                            }
                            _ => {}
                        }
                        ControlFlow::Continue(())
                    },
                    move |n| {
                        tick_state.peer_count.store(n as u64, Ordering::Relaxed);
                        ControlFlow::Continue(())
                    },
                    ban_rx,
                )
                .await;

                let n = state.gossip_restarts.fetch_add(1, Ordering::Relaxed) + 1;
                state.peer_count.store(0, Ordering::Relaxed);
                log::warn!(
                    "gossip task exited (swarm stream ended); restart #{n} in {}s",
                    RESTART_BACKOFF.as_secs()
                );
                tokio::time::sleep(RESTART_BACKOFF).await;
            }
        });
    }

    // Index sweep task: build the pubkey→leaf-index map at cold start, then only sweep
    // the newly-appended tail (indices are append-only), so `/account?pubkey=` resolves
    // the index itself — no indexer needed.
    {
        let state = state.clone();
        tokio::spawn(async move {
            loop {
                let tip = state.tip.read().unwrap().clone();
                if let Some(tip) = tip {
                    let root = staking_epoch_ledger_hash(&tip.header);
                    let covered = state
                        .index
                        .read()
                        .unwrap()
                        .as_ref()
                        .map(|c| c.covered)
                        .unwrap_or(0);
                    match sweep_index_map(state.chain_id, state.peers, root, covered).await {
                        Ok((num, pairs)) if num > covered => {
                            let mut guard = state.index.write().unwrap();
                            let cache = guard.get_or_insert_with(|| IndexCache {
                                covered: 0,
                                map: HashMap::new(),
                            });
                            for (pk, idx) in pairs {
                                cache.map.insert(index_map::addr_key(&pk), idx);
                            }
                            cache.covered = num;
                            log::info!(
                                "pubkey→index map: +{} account(s) (now {num} covered)",
                                num - covered
                            );
                        }
                        Ok(_) => {} // already up to date
                        Err(e) => log::warn!("epoch-ledger sweep failed: {e}"),
                    }
                }
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
    }

    if let Some(config) = cross_check {
        spawn_cross_check(state.clone(), config);
    }

    let registry = metrics_endpoint(&state, p2p_metrics, &verify_metrics);
    let mut app = Router::new()
        .route("/health", get(health))
        .route("/healthz", get(health))
        .route("/ready", get(ready))
        .route("/status", get(status))
        .route("/tip", get(tip))
        .route("/account", get(account))
        .route("/mempool", get(mempool))
        .route("/submit", post(submit));
    match metrics_config.addr {
        Some(metrics_addr) => serve_metrics(metrics_addr, registry).await,
        None => {
            app = app
                .route("/metrics", get(metrics))
                .layer(Extension(registry))
        }
    }
    let app = app.with_state(state);

    eprintln!("mina-light-node-server on http://{addr} ({network}) — trustless reads + submit");
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    axum::serve(listener, app).await.expect("serve");
}

type ApiError = (StatusCode, Json<serde_json::Value>);

fn err(code: StatusCode, msg: impl Into<String>) -> ApiError {
    (code, Json(serde_json::json!({ "error": msg.into() })))
}

async fn health(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    let last = state.last_verified_unix.load(Ordering::Relaxed);
    let since = if last == 0 {
        serde_json::Value::Null
    } else {
        now_unix().saturating_sub(last).into()
    };
    Json(serde_json::json!({
        "status": "ok",
        "network": state.network,
        "uptime_secs": state.started.elapsed().as_secs(),
        "verified": state.verified.load(Ordering::Relaxed),
        "rejected": state.rejected.load(Ordering::Relaxed),
        "seconds_since_last_verified": since,
    }))
}

#[derive(Serialize)]
struct TipResponse {
    network: String,
    height: u32,
    state_hash: String,
    staking_epoch_ledger_hash: String,
    /// Seconds since this tip was proof-verified — so a single `/tip` call is
    /// self-describing about freshness (a frozen tip is otherwise indistinguishable
    /// from a current one). `None` only in the brief window before the first verify.
    seconds_since_verified: Option<u64>,
    /// False once the tip is older than the staleness threshold — the block source may
    /// be stalled; treat the data as possibly out of date.
    fresh: bool,
}

async fn tip(State(state): State<Arc<AppState>>) -> Result<Json<TipResponse>, ApiError> {
    let tip = state.tip.read().unwrap().clone();
    let tip = tip.ok_or_else(|| err(StatusCode::SERVICE_UNAVAILABLE, "no verified tip yet"))?;
    let f = freshness(&state);
    Ok(Json(TipResponse {
        network: state.network.clone(),
        height: tip.height,
        state_hash: tip.state_hash,
        staking_epoch_ledger_hash: staking_epoch_ledger_hash(&tip.header).to_string(),
        seconds_since_verified: f.seconds_since_verified,
        fresh: f.is_fresh,
    }))
}

/// Readiness probe — distinct from `/health` (liveness). `/health` always answers 200
/// while the process is up; `/ready` returns 503 until there's a *fresh* verified tip,
/// so an orchestrator/LB routes traffic only to a node actually serving current state.
/// Gating on this endpoint (not `/health`) avoids the classic trap where a liveness
/// probe kills a container that is merely still syncing.
async fn ready(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let f = freshness(&state);
    let has_tip = state.tip.read().unwrap().is_some();
    let readiness = Readiness::of(has_tip, &f, state.cross_check.is_conflict());
    (
        readiness.status_code(),
        Json(serde_json::json!({
            "status": readiness.message(),
            "seconds_since_verified": f.seconds_since_verified,
            "stale_after_secs": state.stale_secs,
            "last_unanchored_reason": state.anchor.as_ref().and_then(|a| a.status().last_refusal),
        })),
    )
}

/// What `/ready` answers, in order of precedence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Readiness {
    /// No tip has been verified yet.
    NoTip,
    /// The last verified tip is older than the staleness threshold.
    Stale,
    /// Other nodes contradict this node's chain (see `/status` `cross_check`).
    Contradicted,
    Ready,
}

impl Readiness {
    fn of(has_tip: bool, freshness: &Freshness, cross_check_conflict: bool) -> Self {
        if !has_tip {
            Readiness::NoTip
        } else if !freshness.is_fresh {
            Readiness::Stale
        } else if cross_check_conflict {
            Readiness::Contradicted
        } else {
            Readiness::Ready
        }
    }

    fn status_code(self) -> StatusCode {
        match self {
            Readiness::Ready => StatusCode::OK,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn message(self) -> &'static str {
        match self {
            Readiness::NoTip => "no verified tip yet",
            Readiness::Stale => "stale",
            Readiness::Contradicted => {
                "other nodes contradict this chain (see /status cross_check)"
            }
            Readiness::Ready => "ready",
        }
    }
}

#[derive(Serialize)]
struct StatusResponse {
    network: String,
    // chain (proof-verified)
    height: u32,
    state_hash: String,
    epoch: u32,
    global_slot: u32,
    /// Ouroboros chain-quality / censorship-resistance signal (lower = unhealthier).
    min_window_density: u32,
    staking_epoch_ledger_hash: String,
    // node / monitor
    peers: u64,
    verified: u64,
    rejected: u64,
    /// Gossiped blocks that could not be decoded (should be 0).
    undecodable: u64,
    reorgs: u64,
    forks: u64,
    banned: u64,
    /// Times the gossip task has been restarted (non-zero ⇒ p2p dropped at least once).
    gossip_restarts: u64,
    uptime_secs: u64,
    /// Sync freshness; `null` until the first verified tip.
    seconds_since_last_verified: Option<u64>,
    /// `null` when anchoring is off.
    anchoring: Option<AnchoringStatus>,
    /// The latest comparison with other nodes; `null` before the first, or when off.
    cross_check: Option<CrossCheckReport>,
}

/// Rich health + chain-quality view — the integrity monitor's read model.
async fn status(State(state): State<Arc<AppState>>) -> Result<Json<StatusResponse>, ApiError> {
    let tip = state
        .tip
        .read()
        .unwrap()
        .clone()
        .ok_or_else(|| err(StatusCode::SERVICE_UNAVAILABLE, "no verified tip yet"))?;
    let cs = &tip.header.protocol_state.body.consensus_state;
    let last = state.last_verified_unix.load(Ordering::Relaxed);
    Ok(Json(StatusResponse {
        network: state.network.clone(),
        height: tip.height,
        state_hash: tip.state_hash.clone(),
        epoch: cs.epoch_count.as_u32(),
        global_slot: cs.global_slot_since_genesis.as_u32(),
        min_window_density: cs.min_window_density.as_u32(),
        staking_epoch_ledger_hash: staking_epoch_ledger_hash(&tip.header).to_string(),
        peers: state.peer_count.load(Ordering::Relaxed),
        verified: state.verified.load(Ordering::Relaxed),
        rejected: state.rejected.load(Ordering::Relaxed),
        undecodable: state.undecodable.load(Ordering::Relaxed),
        reorgs: state.reorgs.load(Ordering::Relaxed),
        forks: state.forks.load(Ordering::Relaxed),
        banned: state.banned.load(Ordering::Relaxed),
        gossip_restarts: state.gossip_restarts.load(Ordering::Relaxed),
        uptime_secs: state.started.elapsed().as_secs(),
        seconds_since_last_verified: (last != 0).then(|| now_unix().saturating_sub(last)),
        anchoring: state.anchor.as_ref().map(AnchorGate::status),
        cross_check: state.cross_check.get(),
    }))
}

/// What `/metrics` renders: the node's state, the process, the allocator and the tokio
/// runtime, read at scrape time, what the verifier records as it goes, and the p2p layer's
/// metrics.
fn metrics_endpoint(
    state: &Arc<AppState>,
    p2p: P2pRegistry,
    verify: &VerifyMetrics,
) -> Arc<MetricsEndpoint> {
    let mut registry = Registry::default();
    verify.register(&mut registry);
    let scraped = state.clone();
    registry.register_collector(Box::new(SnapshotCollector::new(move || {
        metric_snapshot(&scraped)
    })));
    #[cfg(target_os = "linux")]
    registry.register_collector(Box::new(metric::ProcessCollector));
    #[cfg(not(target_env = "msvc"))]
    registry.register_collector(Box::new(metric::JemallocCollector));
    registry.register_collector(Box::new(RuntimeCollector::new(
        tokio::runtime::Handle::current(),
    )));
    Arc::new(MetricsEndpoint::new(registry, p2p))
}

/// Serves `/metrics` alone on `addr`, away from the HTTP API. Binds before returning, so a
/// bad address stops the node at start-up.
async fn serve_metrics(addr: SocketAddr, registry: Arc<MetricsEndpoint>) {
    let app = Router::new()
        .route("/metrics", get(metrics))
        .layer(Extension(registry));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind LIGHT_NODE_METRICS_ADDR");
    log::info!("metrics on http://{addr}/metrics, not on the HTTP API");
    tokio::spawn(async move { axum::serve(listener, app).await.expect("serve metrics") });
}

/// Prometheus exposition — the integrity monitor scrapes this (alert on tip staleness,
/// reorg depth, low density, rejected blocks, etc.).
async fn metrics(Extension(endpoint): Extension<Arc<MetricsEndpoint>>) -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, metric::CONTENT_TYPE)],
        endpoint.render(),
    )
}

/// What `/metrics` shows of the node's state, read at every scrape.
fn metric_snapshot(state: &AppState) -> Vec<Metric> {
    let cross_check = state.cross_check.get();
    let trust = state
        .anchor
        .iter()
        .flat_map(|anchor| anchor.status().metrics())
        .chain(cross_check.iter().flat_map(CrossCheckReport::metrics));
    let last = state.last_verified_unix.load(Ordering::Relaxed);
    let freshness = (last != 0).then(|| {
        Metric::gauge(
            "mina_light_node_seconds_since_last_verified",
            "sync freshness",
            now_unix().saturating_sub(last),
        )
    });
    let tip = state
        .tip
        .read()
        .unwrap()
        .as_ref()
        .map(tip_metrics)
        .unwrap_or_default();
    block_metrics(state)
        .into_iter()
        .chain(trust)
        .chain(peer_metrics(state))
        .chain(freshness)
        .chain(tip)
        .collect()
}

/// Liveness and the blocks the verifier took or refused.
fn block_metrics(state: &AppState) -> [Metric; 5] {
    [
        Metric::gauge("mina_light_node_up", "1 if the node is serving", 1),
        Metric::gauge(
            "mina_light_node_uptime_seconds",
            "process uptime",
            state.started.elapsed().as_secs(),
        ),
        Metric::counter(
            "mina_light_node_verified_total",
            "blocks whose proof verified",
            state.verified.load(Ordering::Relaxed),
        ),
        Metric::counter(
            "mina_light_node_rejected_total",
            "blocks rejected (invalid proof)",
            state.rejected.load(Ordering::Relaxed),
        ),
        Metric::counter(
            "mina_light_node_undecodable_total",
            "gossiped blocks that could not be decoded",
            state.undecodable.load(Ordering::Relaxed),
        ),
    ]
}

/// Fork choice and the peers the node gossips with.
fn peer_metrics(state: &AppState) -> [Metric; 5] {
    [
        Metric::counter(
            "mina_light_node_reorgs_total",
            "reorgs adopted",
            state.reorgs.load(Ordering::Relaxed),
        ),
        Metric::counter(
            "mina_light_node_forks_total",
            "competing forks seen",
            state.forks.load(Ordering::Relaxed),
        ),
        Metric::gauge(
            "mina_light_node_peers",
            "connected peers",
            state.peer_count.load(Ordering::Relaxed),
        ),
        Metric::counter(
            "mina_light_node_banned_total",
            "peers banned for relaying invalid-proof blocks",
            state.banned.load(Ordering::Relaxed),
        ),
        Metric::counter(
            "mina_light_node_gossip_restarts_total",
            "gossip task restarts after the swarm stream ended",
            state.gossip_restarts.load(Ordering::Relaxed),
        ),
    ]
}

/// Where the verified best tip is.
fn tip_metrics(tip: &TipInfo) -> Vec<Metric> {
    let cs = &tip.header.protocol_state.body.consensus_state;
    vec![
        Metric::gauge(
            "mina_light_node_tip_height",
            "verified best tip height",
            tip.height as u64,
        ),
        Metric::gauge(
            "mina_light_node_epoch",
            "current epoch",
            cs.epoch_count.as_u32() as u64,
        ),
        Metric::gauge(
            "mina_light_node_global_slot",
            "global slot since genesis",
            cs.global_slot_since_genesis.as_u32() as u64,
        ),
        Metric::gauge(
            "mina_light_node_min_window_density",
            "Ouroboros min-window density",
            cs.min_window_density.as_u32() as u64,
        ),
    ]
}

#[derive(Deserialize)]
struct AccountQuery {
    /// Leaf index in the epoch ledger — an untrusted hint. A wrong hint cannot forge a
    /// balance: the path won't fold, or the pubkey won't match. Optional when `pubkey`
    /// is given (resolved from the swept pubkey→index map).
    index: Option<u64>,
    /// Public key to read. Resolves the index from the swept map (if `index` absent) and
    /// is cross-checked against the proved account either way.
    pubkey: Option<String>,
}

#[derive(Serialize)]
struct AccountResponse {
    public_key: String,
    balance: u64,
    nonce: u32,
    /// The verified tip the balance is Merkle-proved against.
    anchored_height: u32,
    anchored_state_hash: String,
    /// Reads anchor to the (finalized) staking epoch ledger, not the staged tip.
    ledger: &'static str,
}

async fn account(
    State(state): State<Arc<AppState>>,
    Query(q): Query<AccountQuery>,
) -> Result<Json<AccountResponse>, ApiError> {
    let tip = state
        .tip
        .read()
        .unwrap()
        .clone()
        .ok_or_else(|| err(StatusCode::SERVICE_UNAVAILABLE, "no verified tip yet"))?;
    let root = staking_epoch_ledger_hash(&tip.header);

    // Resolve the leaf index: an explicit hint, else from the swept pubkey→index map
    // (monotonic across epochs, so no epoch-root check is needed).
    let index = match (q.index, &q.pubkey) {
        (Some(i), _) => i,
        (None, Some(pk)) => {
            let cache = state.index.read().unwrap();
            match cache.as_ref() {
                Some(c) => *c.map.get(&index_map::addr_key(pk)).ok_or_else(|| {
                    err(
                        StatusCode::NOT_FOUND,
                        format!("{pk} not in the epoch ledger"),
                    )
                })?,
                None => {
                    return Err(err(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "pubkey→index map not ready (sweeping epoch ledger)",
                    ))
                }
            }
        }
        (None, None) => return Err(err(StatusCode::BAD_REQUEST, "provide ?pubkey= or ?index=")),
    };

    // UNTRUSTED fetch: walk the sync-ledger for the account + Merkle path.
    let queries = sync_ledger_queries(index, LEDGER_DEPTH);
    let answers = rpc_net::fetch_sync_ledger_answers::<AnswerSyncLedgerQueryV5, _, _>(
        state.chain_id,
        state.peers,
        root.clone(),
        &queries,
        Duration::from_secs(60),
    )
    .await
    .map_err(|e| {
        err(
            StatusCode::BAD_GATEWAY,
            format!("sync-ledger fetch failed: {e}"),
        )
    })?;

    // TRUST GATE: fold account + path onto the proven epoch-ledger root.
    let acct = verify_account_at_root(&root, index, LEDGER_DEPTH, &answers).map_err(|e| {
        err(
            StatusCode::BAD_GATEWAY,
            format!("account did not verify: {e}"),
        )
    })?;

    let public_key = acct.public_key.into_address();
    if let Some(want) = &q.pubkey {
        if &public_key != want {
            return Err(err(
                StatusCode::NOT_FOUND,
                format!("index {index} holds {public_key}, not requested {want}"),
            ));
        }
    }

    Ok(Json(AccountResponse {
        public_key,
        balance: acct.balance.as_u64(),
        nonce: acct.nonce.as_u32(),
        anchored_height: tip.height,
        anchored_state_hash: tip.state_hash,
        ledger: "staking_epoch",
    }))
}

#[derive(Serialize)]
struct MempoolResponse {
    /// Total pending transactions in the view (after expiry) — the full set, not the page.
    count: usize,
    page: usize,
    limit: usize,
    transactions: Vec<MempoolTx>,
}

/// A decoded pending transaction. Best-effort + untrusted (a gossip view, not an
/// authoritative pool); the fields are what an explorer / Rosetta caller expects.
#[derive(Serialize)]
struct MempoolTx {
    /// Canonical Mina tx hash (`5J…`) — the Rosetta `transaction_identifier`.
    id: String,
    /// `payment` | `delegation` | `zkapp`.
    kind: &'static str,
    /// Fee payer / source (B62).
    from: String,
    /// Payment receiver or new delegate (B62); `null` for zkApp commands.
    to: Option<String>,
    /// Amount in nanomina; `null` for delegation / zkApp.
    amount: Option<u64>,
    /// Fee in nanomina.
    fee: u64,
    nonce: u32,
    /// Memo, base58check-encoded (as explorers show it).
    memo: String,
    /// Seconds this tx has been in our view.
    seconds_pending: u64,
}

/// Decode a pending command into the API shape. All conversions are infallible getters
/// on the p2p types (pubkeys via `Base58CheckOfBinProt`'s `Display`, currency via
/// `as_u64`), so this never fails — a zkApp command just carries less (no to/amount).
fn summarize(tx: &mina_relay::mempool::PendingTx) -> MempoolTx {
    let seconds_pending = tx.first_seen.elapsed().as_secs();
    let id = tx.id.clone();
    match &tx.command {
        MinaBaseUserCommandStableV2::SignedCommand(sc) => {
            let common = &sc.payload.common;
            let (kind, to, amount) = match &sc.payload.body {
                MinaBaseSignedCommandPayloadBodyStableV2::Payment(p) => (
                    "payment",
                    Some(p.receiver_pk.to_string()),
                    Some(p.amount.as_u64()),
                ),
                MinaBaseSignedCommandPayloadBodyStableV2::StakeDelegation(
                    MinaBaseStakeDelegationStableV2::SetDelegate { new_delegate },
                ) => ("delegation", Some(new_delegate.to_string()), None),
            };
            MempoolTx {
                id,
                kind,
                from: common.fee_payer_pk.to_string(),
                to,
                amount,
                fee: common.fee.as_u64(),
                nonce: common.nonce.as_u32(),
                memo: common.memo.to_base58check(),
                seconds_pending,
            }
        }
        MinaBaseUserCommandStableV2::ZkappCommand(zc) => {
            let fp = &zc.fee_payer.body;
            MempoolTx {
                id,
                kind: "zkapp",
                from: fp.public_key.to_string(),
                to: None,
                amount: None,
                fee: fp.fee.as_u64(),
                nonce: fp.nonce.as_u32(),
                memo: zc.memo.to_base58check(),
                seconds_pending,
            }
        }
    }
}

#[derive(Deserialize)]
struct MempoolQuery {
    /// 0-based page index (default 0).
    #[serde(default)]
    page: usize,
    /// Page size (default 50, capped at 200).
    limit: Option<usize>,
}

/// Clamp `limit` to `[1, 200]` (default 50) and take the `page`-th slice of `items`.
/// Returns `(effective_limit, page_items)`. A page past the end yields an empty slice.
fn page_slice<T>(items: Vec<T>, page: usize, limit: Option<usize>) -> (usize, Vec<T>) {
    let limit = limit.unwrap_or(50).clamp(1, 200);
    let slice = items
        .into_iter()
        .skip(page.saturating_mul(limit))
        .take(limit)
        .collect();
    (limit, slice)
}

async fn mempool(
    State(state): State<Arc<AppState>>,
    Query(q): Query<MempoolQuery>,
) -> Json<MempoolResponse> {
    let mut view = state.mempool.lock().unwrap();
    view.expire();
    let count = view.len();
    // Newest-first so the freshest txs are page 0 and paging is deterministic per snapshot.
    let mut txs: Vec<MempoolTx> = view.iter().map(summarize).collect();
    txs.sort_by_key(|t| t.seconds_pending);
    let (limit, transactions) = page_slice(txs, q.page, q.limit);
    Json(MempoolResponse {
        count,
        page: q.page,
        limit,
        transactions,
    })
}

#[derive(Deserialize)]
struct SubmitRequest {
    /// A signed `MinaBaseUserCommandStableV2`, hex-encoded binprot.
    tx_hex: String,
}

#[derive(Serialize)]
struct SubmitResponse {
    tx_id: String,
    published: bool,
    echoes: usize,
}

async fn submit(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SubmitRequest>,
) -> Result<Json<SubmitResponse>, ApiError> {
    let bytes = hex::decode(req.tx_hex.trim())
        .map_err(|e| err(StatusCode::BAD_REQUEST, format!("tx_hex not hex: {e}")))?;
    let mut cursor = &bytes[..];
    let cmd = MinaBaseUserCommandStableV2::binprot_read(&mut cursor)
        .map_err(|e| err(StatusCode::BAD_REQUEST, format!("not a user command: {e}")))?;

    let outcome = broadcast_tx(
        state.chain_id,
        state.peers,
        vec![cmd],
        Duration::from_secs(20),
        Duration::from_secs(90),
    )
    .await
    .map_err(|e| err(StatusCode::BAD_GATEWAY, format!("broadcast failed: {e}")))?;

    Ok(Json(SubmitResponse {
        tx_id: outcome.tx_ids.into_iter().next().unwrap_or_default(),
        published: true,
        echoes: outcome.echoes,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_takes_the_first_reason_not_to_serve() {
        let fresh = freshness_at(100, 90, 900);
        let stale = freshness_at(10_000, 90, 900);
        assert_eq!(Readiness::of(false, &fresh, true), Readiness::NoTip);
        assert_eq!(Readiness::of(true, &stale, true), Readiness::Stale);
        assert_eq!(Readiness::of(true, &fresh, true), Readiness::Contradicted);
        assert_eq!(Readiness::of(true, &fresh, false), Readiness::Ready);
        assert_eq!(Readiness::Ready.status_code(), StatusCode::OK);
        assert_eq!(
            Readiness::Contradicted.status_code(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn parse_precomputed_height_normal() {
        assert_eq!(
            parse_precomputed_height("devnet-527923-3NLUJH2BCEE"),
            Some(527923)
        );
    }

    #[test]
    fn parse_precomputed_height_network_with_dash() {
        // The net prefix contains '-'; height must still be the second-to-last segment.
        assert_eq!(
            parse_precomputed_height("mesa-mut-302075-3NKueNRxvz"),
            Some(302075)
        );
    }

    #[test]
    fn parse_precomputed_height_rejects_bad_shapes() {
        assert_eq!(parse_precomputed_height("noseparators"), None);
        assert_eq!(parse_precomputed_height("net-only"), None); // only one '-'
        assert_eq!(parse_precomputed_height("net-notanumber-hash"), None);
    }

    #[test]
    fn freshness_no_verification_yet() {
        let f = freshness_at(1_000, 0, 900);
        assert_eq!(f.seconds_since_verified, None);
        assert!(!f.is_fresh);
    }

    #[test]
    fn freshness_within_threshold_is_fresh() {
        let f = freshness_at(1_500, 1_000, 900); // 500s old, threshold 900
        assert_eq!(f.seconds_since_verified, Some(500));
        assert!(f.is_fresh);
    }

    #[test]
    fn freshness_at_threshold_is_still_fresh() {
        let f = freshness_at(1_900, 1_000, 900); // exactly 900s old
        assert_eq!(f.seconds_since_verified, Some(900));
        assert!(f.is_fresh);
    }

    #[test]
    fn freshness_past_threshold_is_stale() {
        let f = freshness_at(2_000, 1_000, 900); // 1000s old, threshold 900
        assert_eq!(f.seconds_since_verified, Some(1_000));
        assert!(!f.is_fresh);
    }

    #[test]
    fn freshness_clock_skew_saturates_to_zero() {
        // last_verified in the "future" (clock skew) must not underflow.
        let f = freshness_at(1_000, 1_050, 900);
        assert_eq!(f.seconds_since_verified, Some(0));
        assert!(f.is_fresh);
    }

    #[test]
    fn summarize_decodes_a_real_payment() {
        // Fixture: a real devnet payment (captured off tx-pool gossip). Ground truth is
        // the daemon's own decode of the same command.
        let hex = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/devnet_payment.hex"
        ))
        .trim();
        let bytes = hex::decode(hex).expect("fixture is valid hex");
        let command = MinaBaseUserCommandStableV2::binprot_read(&mut &bytes[..])
            .expect("fixture decodes as a user command");
        let tx = mina_relay::mempool::PendingTx {
            id: mina_relay::mempool::command_id(&command),
            command,
            first_seen: Instant::now(),
        };

        let s = summarize(&tx);
        assert_eq!(s.kind, "payment");
        assert_eq!(s.id, "5Jtzfmp53di1grF4GfxhkG8knbtpJDjqQamGCQKUkek4eb7sFrki");
        assert_eq!(
            s.from,
            "B62qp3B9VW1ir5qL1MWRwr6ecjC2NZbGr8vysGeme9vXGcFXTMNXb2t"
        );
        assert_eq!(
            s.to.as_deref(),
            Some("B62qp3B9VW1ir5qL1MWRwr6ecjC2NZbGr8vysGeme9vXGcFXTMNXb2t")
        );
        assert_eq!(s.amount, Some(10_000_000));
        assert_eq!(s.fee, 10_000_000);
        assert_eq!(s.nonce, 724_636);
        assert_eq!(
            s.memo,
            "E4YzjHJ6ds2xcGuWvfVGQzp6HXhk5R2c5xrj9apXH5ER941pRxqmS"
        );
    }

    #[test]
    fn page_slice_defaults_and_clamps_limit() {
        let items: Vec<u32> = (0..300).collect();
        // default 50
        assert_eq!(page_slice(items.clone(), 0, None).0, 50);
        // clamp low: 0 -> 1
        assert_eq!(page_slice(items.clone(), 0, Some(0)).0, 1);
        // clamp high: >200 -> 200
        assert_eq!(page_slice(items.clone(), 0, Some(1000)).0, 200);
        // in range preserved
        assert_eq!(page_slice(items, 0, Some(25)).0, 25);
    }

    #[test]
    fn page_slice_pages_correctly() {
        let items: Vec<u32> = (0..25).collect();
        let (_, p0) = page_slice(items.clone(), 0, Some(10));
        assert_eq!(p0, (0..10).collect::<Vec<_>>());
        let (_, p1) = page_slice(items.clone(), 1, Some(10));
        assert_eq!(p1, (10..20).collect::<Vec<_>>());
        // last, partial page
        let (_, p2) = page_slice(items.clone(), 2, Some(10));
        assert_eq!(p2, (20..25).collect::<Vec<_>>());
        // past the end -> empty
        let (_, p3) = page_slice(items, 3, Some(10));
        assert!(p3.is_empty());
    }

    #[test]
    fn parse_peer_override_splits_and_trims() {
        assert_eq!(
            parse_peer_override("/ip4/1.2.3.4/tcp/8302 , /dns4/hub/tcp/10003"),
            Some(vec![
                "/ip4/1.2.3.4/tcp/8302".to_string(),
                "/dns4/hub/tcp/10003".to_string(),
            ])
        );
    }

    #[test]
    fn parse_peer_override_drops_blank_entries() {
        assert_eq!(
            parse_peer_override("/ip4/1.2.3.4/tcp/8302,,  ,"),
            Some(vec!["/ip4/1.2.3.4/tcp/8302".to_string()])
        );
    }

    #[test]
    fn parse_peer_override_all_blank_is_none() {
        assert_eq!(parse_peer_override(""), None);
        assert_eq!(parse_peer_override("  , , "), None);
    }
}
