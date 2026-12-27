#!/usr/bin/env bash
# Runs a local network. Node i serves JSON-RPC on port 8545 + i.
#
#   scripts/localnet.sh start [validators] [observers]   create (if needed) and start all nodes
#   scripts/localnet.sh create [validators] [observers]  only create it
#   scripts/localnet.sh start-node <i>                   start one node
#   scripts/localnet.sh stop-node <i> [signal]           stop one node
#   scripts/localnet.sh stop                             stop all nodes
#   scripts/localnet.sh status                           show consensus and EVM state of all nodes
#
# Environment: LOCALNET_DIR (default ./localnet), PROFILE (debug or release),
# EXTRA_ARGS (for every node), TESTNET_ARGS (for rethticeti-testnet), PORT_OFFSET (added to all
# ports). A node uses its own node<i>/genesis.json instead of the common one if there is one.
set -euo pipefail
cd "$(dirname "$0")/.."

dir=${LOCALNET_DIR:-localnet}
profile=${PROFILE:-release}
bin=${CARGO_TARGET_DIR:-target}/$profile
http=$((8545 + ${PORT_OFFSET:-0}))
p2p=$((30400 + ${PORT_OFFSET:-0}))

pid_of() {
  local pid
  pid=$(cat "$dir/node$1/pid" 2>/dev/null) || return 1
  # Guard against a recycled pid.
  ps -p "$pid" -o command= 2>/dev/null | grep -q "rethticeti node .*$dir/node$1/data" && echo "$pid"
}

start_node() {
  local i=$1 node="$dir/node$1" key=() genesis="$dir/genesis.json"
  if pid_of "$i" >/dev/null; then echo "node$i is already running"; return; fi
  [[ -f $node/validator.key ]] && key=(--mysticeti.key "$node/validator.key")
  [[ -f $node/genesis.json ]] && genesis="$node/genesis.json"
  # shellcheck disable=SC2086
  nohup "$bin/rethticeti" node \
    --chain "$genesis" --datadir "$node/data" \
    ${key[@]+"${key[@]}"} \
    --p2p-secret-key "$node/p2p.key" --addr 127.0.0.1 --port $((p2p + i)) \
    --disable-discovery --nat none --trusted-peers "$(cat "$dir/peers")" --trusted-only \
    --http --http.port $((http + i)) --http.api eth,net,web3,txpool \
    --ipcdisable --log.file.max-files 0 --color never ${EXTRA_ARGS:-} \
    >>"$node/log" 2>&1 &
  echo $! >"$node/pid"
  echo "node$i started: http://127.0.0.1:$((http + i)), log in $node/log"
}

stop_node() {
  local pid
  if ! pid=$(pid_of "$1"); then echo "node$1 is not running"; return; fi
  kill "-${2:-TERM}" "$pid"
  while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
  echo "node$1 stopped"
}

nodes() { find "$dir" -maxdepth 1 -name 'node*' | sed 's/.*node//' | sort -n; }

rpc() {
  curl -s -m 3 -H 'content-type: application/json' "http://127.0.0.1:$((http + $1))" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":${3:-[]}}"
}

create() {
  "$bin/rethticeti-testnet" --out "$dir" --validators "${1:-4}" --observers "${2:-0}" \
    --base-port "$p2p" ${TESTNET_ARGS:-}
}

case ${1:-} in
  create) create "${@:2}" ;;
  start)
    if [[ ! -d $dir ]]; then create "${@:2}"; fi
    for i in $(nodes); do start_node "$i"; done
    ;;
  start-node) start_node "$2" ;;
  stop-node) stop_node "$2" "${3:-TERM}" ;;
  stop) for i in $(nodes); do stop_node "$i"; done ;;
  status)
    for i in $(nodes); do
      echo "node$i $(rpc "$i" mysticeti_status) $(rpc "$i" eth_blockNumber)"
    done
    ;;
  *) sed -n '2,14s/^# \{0,1\}//p' "$0"; exit 1 ;;
esac
