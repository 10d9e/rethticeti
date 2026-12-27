#!/bin/sh
# Runs node $1 of the network that rethticeti-testnet created.
set -eu
network=/network/testnet
node=$network/node$1
shift

if [ -n "${NETWORK_DELAY:-}" ]; then
  # Delays everything this node sends, e.g. NETWORK_DELAY="50ms 5ms" for 50 ± 5 ms.
  # shellcheck disable=SC2086
  tc qdisc replace dev eth0 root netem delay $NETWORK_DELAY
fi

[ -f "$node/validator.key" ] && set -- --mysticeti.key "$node/validator.key" "$@"
# shellcheck disable=SC2086
exec rethticeti node \
  --chain "$network/genesis.json" --datadir /data \
  --p2p-secret-key "$node/p2p.key" --port 30303 \
  --disable-discovery --nat none --trusted-peers "$(cat "$network/peers")" --trusted-only \
  --http --http.addr 0.0.0.0 --http.port 8545 --http.api eth,net,web3,txpool \
  --ipcdisable --log.file.max-files 0 --color never ${NODE_ARGS:-} "$@"
