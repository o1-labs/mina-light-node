# mina-light-node

A **trustless Mina light node** — it *joins* the p2p network and *verifies* the
chain from its recursive SNARK proof. Unlike a typical light *client* (an RPC
consumer), this is a real light *node*: it participates in the network.

```
   Mina p2p network ──▶ mina-relay ──(candidate tip)──▶ mina-verify ──▶ verified tip
   (untrusted)          (this repo)                     (separate repo)   + Merkle-proof reads
```

- **Safety** ("never accept a false state") comes from `mina-verify` — one recursive
  proof validates the whole chain (stronger than Bitcoin SPV: no header download).
- **Liveness / censorship-resistance** ("you see the *real, current* chain") comes
  from `mina-relay` — decentralized p2p access across many peers, not a trusted RPC.
  It bootstraps from the seeds, then **discovers the wider network via Kademlia**
  (Mina's `/coda/kad/1.0.0`), reaching ~20+ peers instead of ~2 (eclipse resistance).

## Crates

| Crate | What |
|---|---|
| [`mina-relay`](crates/mina-relay) | The p2p network layer: connect to gossip, receive blocks, tap the mempool, broadcast txs, track peers. **Proof-systems-agnostic** (libp2p + message types only; no verification). Reusable on its own. |
| [`mina-light-node`](crates/mina-light-node) | The product binary: wires `mina-relay` + `mina-verify` into one runnable trustless light node. |

The verifier lives in its own repo, [`MinaProtocol/mina-verify`](https://github.com/MinaProtocol/mina-verify),
because it's consumed independently (MCP server via wasm, mobile app, the trustless
indexer's trust gate). This repo composes it; it does not own it.

## Status

Devnet and mainnet are past the Mesa hardfork, and so is this node: it joins each
network on its post-Mesa chain id, verifies blocks on the post-Mesa keys, and speaks the
post-Mesa p2p RPCs (`get_best_tip` version 3, `answer_sync_ledger_query` version 5, the
32-field account).

Works on post-Mesa devnet and mainnet:

- Join the p2p network and discover peers
- Verify each gossiped block before adopting it as the tip, including blocks with zkApp
  commands
- `/tip`, `/status`, `/health`, `/ready`, `/metrics`
- `/mempool`
- `GET /account` by index and by public key, including zkApp accounts
- `mina-light-node-mapgen` (the baked `pubkey → index` map)
- Fetching the best tip over RPC (`fetch_best_tip`)

A block is verified from its header, both from gossip and from the best-tip RPC. The
header is all the proof covers, and `mina-p2p-messages` still has the pre-Mesa zkApp
layout (8 state elements, where Mesa has 32), so the body of a block with a zkApp command
cannot be decoded. The node never reads block bodies.

`POST /submit` has not been tried on a post-Mesa network.

## Binaries

| Binary | What |
|---|---|
| `mina-light-node` | Headless node: verify-before-ingest, surfaces the verified tip on stdout / `LIGHT_NODE_TIP_FILE`. |
| `mina-light-node-server` | The node **+ a trustless HTTP API** (reads / submit / mempool) — what a Rosetta adapter or a client-side integrity monitor consumes. |

## Build / run

```sh
cargo build
# headless node
MINA_NETWORK=devnet cargo run -p mina-light-node
# node + trustless HTTP API on :8645
MINA_NETWORK=devnet cargo run -p mina-light-node --bin mina-light-node-server
```

### HTTP API (`mina-light-node-server`, env `LIGHT_NODE_HTTP_ADDR`, default `127.0.0.1:8645`)

```sh
curl :8645/health                  # liveness + verify counters + sync freshness
curl :8645/status                  # chain health: height, epoch, global_slot, min_window_density, reorgs, forks
curl :8645/metrics                 # Prometheus exposition (scrape for the integrity monitor)
curl :8645/tip                     # {height, state_hash, staking_epoch_ledger_hash}
curl ':8645/account?index=0'       # trustless balance/nonce by leaf index (instant)
curl ':8645/account?pubkey=B62…'   # by public key (resolved from the swept index map)
curl :8645/mempool                 # best-effort pending tx ids
curl -XPOST :8645/submit -d '{"tx_hex":"…"}'   # broadcast a signed user command
```

Every `/account` answer is Merkle-proved against the verified tip's **staking-epoch-ledger**
root (what peers serve over sync-ledger), so a lying peer is rejected.

With `LIGHT_NODE_METRICS_ADDR` set (an `ip:port`, for example `127.0.0.1:9645`), `/metrics`
is served there alone and no longer on the API address, so a public API port does not show
the node's metrics. `/metrics` uses the OpenMetrics text format. Besides the node's own
`mina_light_node_*` metrics it shows:

- how the node verifies: `mina_light_node_verify_seconds` (how long a proof takes to check),
  `mina_light_node_block_delay_seconds` (how long after its timestamp a block is verified:
  propagation, queueing and the check together), `mina_light_node_verify_queue_blocks`
  (blocks waiting) and `mina_light_node_verify_queue_dropped_total` (blocks dropped from a
  full queue);
- libp2p's: `libp2p_swarm_*` (connections in and out, dial errors, connection setup time and
  lifetime), `libp2p_kad_*` (queries, routing updates, inbound requests) and
  `libp2p_gossipsub_*` (per topic: messages and bytes sent and received, duplicates, mesh
  peers, mesh churn, IWANTs, heartbeat time);
- `libp2p_bandwidth_{inbound,outbound}_bytes_total`, the bytes on the node's p2p streams;
- the standard `process_*` metrics (CPU time, resident memory, threads, open files),
  `jemalloc_*_bytes` (allocated, active, resident, retained, metadata) and `tokio_*`
  (workers, live tasks, the depth of the shared queue).

The p2p metrics start again from zero when the gossip task builds a new swarm.

The server logs to stderr through `env_logger`: `RUST_LOG` picks what is logged (`info`,
`mina_relay=debug,info`; only errors when unset). With `LIGHT_NODE_LOG_FORMAT=json` each line
is a JSON object, for a log collector:

```json
{"ts":"2026-12-22T00:32:13.123Z","level":"INFO","target":"mina_relay::private_peer_watch","msg":"private-peer-1 connected"}
```

`text`, the default, keeps `env_logger`'s own lines. A few lines are not the logger's and stay
plain text in both formats: a configuration error that stops the node, and the start-up line
with the API's address.

[`deploy/monitoring`](deploy/monitoring) runs Prometheus and Grafana for the nodes on one host:
list each node's `LIGHT_NODE_METRICS_ADDR` in `targets.yml`, then

```sh
docker compose -f deploy/monitoring/docker-compose.yml up -d
```

Grafana, on `127.0.0.1:3000`, opens on the **Mina light node** dashboard: the verified tip and
how late blocks are verified, what a relay does for its private peers, libp2p and the
process. `alerts.yml` holds alert rules for a node that stops verifying or loses its peers,
and for a relay whose private peer is gone, or that has no full node for its RPCs or drops
them. `promtool test rules deploy/monitoring/alerts.test.yml` tests the main ones.
Prometheus raises the alerts; sending them on needs an Alertmanager, which is not included.

### Client-side integrity monitor

`/status` + `/metrics` make the node a **trustless system-integrity monitor**: it independently
proves the real chain and exposes the signals to alert on. The tip is fork-choice-tracked
(`ChainMonitor`), so reorgs/forks are counted, not just height. Example Prometheus alerts:
`mina_light_node_seconds_since_last_verified` high (chain stalled / node eclipsed),
`mina_light_node_reorgs_total` rising (deep reorgs), `mina_light_node_min_window_density` low
(chain-quality / censorship), `mina_light_node_rejected_total` > 0 (a peer served bad proofs),
`mina_light_node_undecodable_total` > 0 (the node cannot read some blocks and is blind to them).
Cross-check your Rosetta/RPC tip against `/tip` (and balances against `/account`) to catch a
stale or lying provider. If the verifier can't be built the process exits non-zero (it never
runs "healthy" while verifying nothing).

**Reactive verification.** A peer that relays invalid-proof blocks is disconnected and
blocklisted after a few strikes (`mina_light_node_banned_total`); the node never adopts an
unverified tip regardless. With Kademlia discovery keeping `mina_light_node_peers` high
(~20+), banning a bad peer is safe — there are plenty of honest ones to fall back on. Alert
on `mina_light_node_peers` low (eclipse risk) and `mina_light_node_banned_total` rising.

### Trusted checkpoints

The blockchain proof is only as strong as the proof system. If proofs can be forged (for
example by a quantum computer, which breaks the curves Mina's proofs and signatures use),
a node that trusts only the proof would accept a forged history. Anchoring does not rest
on the proof.

Anchoring is off unless you set `LIGHT_NODE_CHECKPOINT` or `LIGHT_NODE_ANCHOR_FILE`; with
neither, the node adopts any tip whose proof verifies. When on, the node adopts only tips it
can link, by hash, to a block it trusts (the anchor). A
block's state hash is the hash of its parent's state hash and its own contents, so the
link is checked without the proof. A tip links through its parent, or through an ancestry
proof a peer sends (`get_transition_chain_proof`). The anchor follows the chain 290 blocks
(Mina's `k`) behind the tip, so the node never rewrites history below it.

The anchor comes from, in order of preference:

| Source | Set with |
|---|---|
| A block you trust, written `height:state_hash` | `LIGHT_NODE_CHECKPOINT` |
| The anchor the node saved when it last ran | `LIGHT_NODE_ANCHOR_FILE` (a file path; the node writes the anchor there whenever it moves) |
| A block 290 below the first block the node verifies (trust on first use) | `LIGHT_NODE_ANCHOR_FILE` alone, before anything is saved |

When both a checkpoint and a saved anchor exist, the higher one is used. Peers prove
ancestry only about 590 blocks back (their transition frontier and root history, roughly a
day), so a checkpoint must be recent, and a saved anchor older than that cannot be linked.
The node then adopts nothing and `/ready` says why (`last_unanchored_reason`); set a recent
`LIGHT_NODE_CHECKPOINT` to continue. Take a checkpoint from sources you trust, for example
several independent nodes that agree.

`/status` shows `anchoring` (`null` when off; otherwise the anchor, where it came from, how many verified blocks were
refused and why the last one was). Metrics: `mina_light_node_unanchored_total`,
`mina_light_node_anchor_height`.

Anchoring does not apply with `LIGHT_NODE_BLOCKS_DIR` (the precomputed-block tip source).
It does not make the node safe against an attacker who can forge proofs from the start:
with no checkpoint, the first chain it sees is trusted. It stops a forged history from
replacing one the node already follows.

### Cross-checking

With `LIGHT_NODE_CROSS_CHECK_URLS` (comma-separated GraphQL endpoints of other Mina nodes),
the node compares a block of its anchored chain 10 blocks below the tip with each source
every `LIGHT_NODE_CROSS_CHECK_SECS` (default 300). Sources are not trusted: the result is
reported, not acted on. When some source disagrees and no more sources agree than
disagree, `/ready` returns 503. No source is configured by default. Cross-checking needs
anchoring (see above): with the sources set and anchoring off, the node exits with an error.

`/status` shows `cross_check` (each source's verdict). Metrics:
`mina_light_node_cross_check_{agreeing,disagreeing,unavailable,conflict}`. Like anchoring,
it does not apply with `LIGHT_NODE_BLOCKS_DIR`, and every source can be wrong: it makes a
disagreement visible, it does not settle it.

### Relay for a hidden block producer

A block producer can stay off the public network and reach it only through relays: it runs
with `--isolate-network true` and lists each relay with `--peer` and `--direct-peer`. A
light node can be one of those relays. It passes the producer's gossip to the network and
the network's gossip to the producer, and it never names the producer to other peers.

| Setting | Variable |
|---|---|
| A file holding the node's libp2p key, created on first start, so the peer ID stays the same and the producer can name the node | `LIGHT_NODE_P2P_KEY` |
| The producer, as a peer ID or a multiaddress ending in `/p2p/<peer ID>`; comma-separated for more than one | `LIGHT_NODE_PRIVATE_PEERS` |

For each private peer the node:

- sends it every gossip message and takes every message from it (an explicit gossip peer,
  libp2p's name for the daemon's `--direct-peer`);
- dials it if an address is given, and dials again while it is not connected;
- never bans it;
- forwards the RPC streams it opens to a full node (below);
- keeps it out of the Kademlia routing table, the only place the node takes peers from when
  it answers a lookup. The node answers no lookups today: Kademlia stays in client mode
  without a confirmed external address. Keeping the producer out of the table keeps it
  hidden if that changes.

The light node holds no ledger and no block bodies, so it answers none of the producer's
RPCs itself: it forwards them. Each RPC stream the producer opens, to bootstrap or catch
up, is passed on byte for byte to a full node the light node is connected to. The producer
checks every answer as it would any peer's, and the full node sees the light node, not the
producer. All of a producer's RPCs go to the same full node while it takes them, so a
bootstrap sees one chain; when that node refuses a stream or disconnects, another is asked.
Other peers still cannot open RPC streams to the light node.

A producer can bootstrap and catch up behind a light node alone. Run two relays, so it
stays on the network while one restarts.

What the relay does for its private peers is in `/metrics`, under `mina_relay_`. No metric
is labelled with a private peer's ID.

| Metric | Shows |
|---|---|
| `mina_relay_private_peers`, `mina_relay_private_peers_connected` | private peers configured, and connected now |
| `mina_relay_private_peer_disconnects_total` | times a private peer lost its last connection |
| `mina_relay_private_peer_messages_total{kind}` | gossip messages private peers published through the node: `block`, `snark_pool`, `transaction_pool`, `other` |
| `mina_relay_rpc_streams_total{outcome}` | RPC streams private peers opened: `forwarded`, or `dropped` when no full node took them |
| `mina_relay_rpc_upstream_attempts_total{result}` | full nodes asked to take a stream: `opened` or `refused` |
| `mina_relay_rpc_full_nodes` | connected full nodes streams can go to |
| `mina_relay_rpc_open_streams`, `mina_relay_rpc_stream_seconds` | forwarded streams open now, and how long they stay open |
| `mina_relay_rpc_bytes_total{direction}` | bytes forwarded, `to_full_node` (queries) and `to_private_peer` (answers) |

The logs name a private peer by its place in `LIGHT_NODE_PRIVATE_PEERS`, `private-peer-1` for
the first, never by its peer ID. That holds for every line, libp2p's included: where a line
would name a private peer's ID, the alias is written instead. The node logs when a private
peer connects (info) and loses its last connection (warning), each block it publishes
(info), which full node takes its RPC streams (info) and each stream it drops (warning).

### Baked `pubkey → index` map

By-public-key needs a `pubkey → leaf-index` map (the sync-ledger RPC indexes by leaf, not
key). It's an **untrusted hint** — every read still re-proves Merkle inclusion — so it ships
in the image. Generate it with `mapgen` and point the server at it via `LIGHT_NODE_INDEX_MAP`:

```sh
MINA_NETWORK=devnet cargo run -p mina-light-node --bin mina-light-node-mapgen devnet.bin
LIGHT_NODE_INDEX_MAP=devnet.bin MINA_NETWORK=devnet cargo run -p mina-light-node --bin mina-light-node-server
```

The release pipeline runs `mapgen` per network, **bakes the map into the image** and attaches
it to the GitHub Release. Without a baked map the server falls back to sweeping the epoch
ledger at cold start (minutes on a large ledger). The map is generated by an RPC sweep, not
the S3 RocksDB tarball — see [`docs/`](docs/) (the tarball stores the leaf index in Mina's
internal RocksDB `Location` encoding, which the sweep sidesteps).

## Roadmap (see the trustless-light-stack arch doc)

- [x] Wire the **trust gate**: verify each gossiped block's proof before ingest
      (`verify_tip` + `ChainMonitor`); validated on live devnet.
- [x] **Account reads**: `GET /account?pubkey=&index=` Merkle-proves balance/nonce against
      the verified staking-epoch-ledger root; validated on devnet (account 0 + by-pubkey).
- [x] **Mempool tap**: tx-pool gossip → bounded, TTL'd view (`mempool::MempoolView`),
      keyed by the canonical Mina tx hash; `GET /mempool`.
- [x] **Broadcast**: `POST /submit` publishes a signed tx to the tx-pool gossip topic.
- [x] **Liveness cross-check** (expose side): `GET /tip` is the proof-verified tip a
      consumer compares against a less-trusted source to flag divergence.
- [x] **HTTP/RPC surface** + deploy glue (`mina-light-node-server`, see `deploy/`).
- [x] **Baked `pubkey→index` map** built by `mapgen` at release time, baked into the image
      + attached to the release (removes the cold-start sweep); env `LIGHT_NODE_INDEX_MAP`.
- [ ] Generate the map from the S3 RocksDB epoch-ledger tarball (vs the current RPC sweep).
- [ ] Optional **GraphQL facade** for existing Mina clients.
