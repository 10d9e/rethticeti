#!/usr/bin/env bash
# Compiles ValidatorSet.sol into the bytecode that the node embeds. With --check, only reports whether
# that is up to date.
set -euo pipefail
cd "$(dirname "$0")"
target=../crates/node/src/validator_set.hex
code=$(forge inspect ValidatorSet deployedBytecode)
if [[ ${1:-} == --check ]]; then
  [[ $code == "$(cat "$target")" ]] || { echo "$target is outdated, run contracts/build.sh"; exit 1; }
else
  echo "$code" >"$target"
fi
