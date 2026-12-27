#!/bin/sh
# Healthy means that the RPC server answers and that the node has consensus peers.
curl -sf -m 2 -H 'content-type: application/json' http://127.0.0.1:8545 \
  -d '{"jsonrpc":"2.0","id":1,"method":"mysticeti_status","params":[]}' |
  grep -q '"consensusPeers":[1-9]'
