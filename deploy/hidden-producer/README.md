# A hidden block producer

A Mina block producer with no connection to the outside: it talks only to two light nodes,
which relay for it. The network sees the relays, never the producer's address.

```
              inside (no route out)          outside
producer ─┬─ relay-1 ─────────────────────── Mina network
          └─ relay-2 ─────────────────────── Mina network
```

`inside` is an internal Docker network. The producer has no route out, no DNS for outside
names, no published ports, and no way to reach the host. Its own `--isolate-network` flag is a
second lock: the daemon connects to the two relays and nobody else.

How the relays work is in the main [README](../../README.md#relay-for-a-hidden-block-producer).

## Start it

You need Docker 28 or newer, with Compose 2.23.1 or newer, and about 8 GB of free memory.

1. Make the libp2p keys of the producer and the relays:

   ```sh
   ./setup.sh
   ```

2. Copy your block producer key to `keys/producer/wallet`, readable by you alone
   (`chmod 600`), and put its password in `.env` as `MINA_PRIVKEY_PASS`. To only try this
   out, make a new key, which has no stake and so never produces a block:

   ```sh
   docker run --rm --network none --user "$(id -u):$(id -g)" -v "$PWD/keys/producer:/keys" \
     -w /tmp -e MINA_PRIVKEY_PASS=<password> --entrypoint mina \
     minaprotocol/mina-daemon:4.0.6-a58f371-noble-devnet \
     advanced generate-keypair --privkey-path /keys/wallet
   ```

3. Start it:

   ```sh
   docker compose up -d
   ```

The first start takes a while: the daemon makes its proving keys, then bootstraps through the
relays. On a 4-core machine it was synced after 12 minutes.

This is devnet. For mainnet, change both images in `.env`.

Keep `keys/`: with a new libp2p key a relay has a new peer ID, and the producer no longer
knows it.

## Check it

The producer is synced, with two peers:

```sh
docker compose exec producer mina client status
```

It cannot reach the internet (this must fail):

```sh
docker compose exec producer curl -m 5 https://minaprotocol.com
```

A relay has the producer connected, and full nodes to pass its RPCs to:

```sh
curl -s http://127.0.0.1:8645/metrics | grep -E 'private_peers_connected|rpc_full_nodes'
```

The second relay is on port 8646. Both APIs listen on this host only.

## Report uptime to the Delegation Program

The Mina Foundation Delegation Program scores a producer by the reports its daemon posts to
the program's server. The hidden producer has no way to reach that server, so by default it
reports nothing.

To let the reports out, uncomment this line in `.env` (add it if your `.env` is older):

```sh
COMPOSE_FILE=docker-compose.yml:docker-compose.uptime.yml
```

and run `docker compose up -d` again. This restarts the producer with
[`docker-compose.uptime.yml`](docker-compose.uptime.yml) added:

- `uptime-proxy`, a [Caddy](https://caddyserver.com) reverse proxy, on both networks. It
  passes the reports, and only those, to `uptime-backend.minaprotocol.com` over HTTPS;
- the daemon's uptime flags, with the proxy as the URL. The producer key signs the reports.

Once synced, the daemon sends a report every five slots (7.5 minutes). When there is work to
prove, it makes a SNARK proof for the report, which takes some CPU each time. It logs each
report the server accepted:

```sh
docker compose logs producer | grep 'Sent block with'
```

The program's server records the address a report comes from. It sees the proxy's, so with
relays on machines of their own, run the proxy on one of those, never next to the producer.

## What it does not do

- **It hides where the producer is, not who it is.** Blocks carry the producer's public key,
  and its gossip carries its peer ID.
- **On one host, the relays share the producer's fate.** Flooding the host's public address
  cuts off all three. To protect a real producer, run each relay on a machine of its own, with
  its own public address, and join them to the producer over a private network such as
  WireGuard. Then give the producer the relays' private addresses, and let its firewall allow
  only those, on port 8302.
- **It does not guard the host.** Whoever controls the host, or Docker on it, has the keys.
