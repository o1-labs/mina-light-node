#!/usr/bin/env bash
# Make the libp2p keys of the producer and its relays, and write their peer IDs to .env, where
# docker-compose.yml reads them. Run it again at any time: it keeps the keys it finds.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
umask 077

[[ -f .env ]] || cp .env.example .env
run_as="$(id -u):$(id -g)"

setting() { sed -n "s/^$1=//p" .env; }

save() { # save <name> <value>
  local rest
  rest=$(grep -v "^$1=" .env)
  printf '%s\n%s=%s\n' "$rest" "$1" "$2" >.env
}

# The producer's peer ID; its key is encrypted with MINA_LIBP2P_PASS.
producer_peer_id() {
  local dir=keys/producer
  mkdir -p "$dir"
  if [[ ! -f $dir/libp2p ]]; then
    docker run --rm --network none --user "$run_as" -v "$PWD/$dir:/keys" -w /tmp \
      -e MINA_LIBP2P_PASS="$(setting MINA_LIBP2P_PASS)" --entrypoint mina \
      "$(setting MINA_DAEMON_IMAGE)" libp2p generate-keypair --privkey-path /keys/libp2p \
      >/dev/null || return
  fi
  cat "$dir/libp2p.peerid"
}

# A relay's peer ID. The light node makes its key on first start and logs the peer ID, so
# start it for a moment, with no network.
relay_peer_id() { # relay_peer_id <relay>
  local dir=keys/$1 container peer_id=""
  mkdir -p "$dir"
  container=$(docker run -d --network none --user "$run_as" -v "$PWD/$dir:/keys" \
    -e LIGHT_NODE_P2P_KEY=/keys/p2p.key "$(setting LIGHT_NODE_IMAGE)")
  for _ in {1..40}; do
    peer_id=$(docker logs "$container" 2>&1 | sed -n 's/.*local peer id: //p' | head -1)
    [[ -z $peer_id ]] || break
    sleep 0.25
  done
  docker rm -f "$container" >/dev/null
  [[ -n $peer_id ]] || { echo "$1 did not log a peer ID" >&2; return 1; }
  echo "$peer_id"
}

[[ -n $(setting MINA_LIBP2P_PASS) ]] ||
  save MINA_LIBP2P_PASS "$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
save RUN_AS "$run_as"

producer=$(producer_peer_id)
save PRODUCER_PEER_ID "$producer"
for n in 1 2; do
  peer_id=$(relay_peer_id "relay-$n")
  save "RELAY_${n}_PEER_ID" "$peer_id"
done

grep '_PEER_ID=' .env
[[ -f keys/producer/wallet ]] ||
  echo "Now put your block producer key in keys/producer/wallet, and its password in .env."
