#!/usr/bin/env python3
"""End-to-end test: runs a local network of real nodes and injects failures.

Needs built binaries (`cargo build`, or `--release` with PROFILE=release) and foundry's `cast` for
signing. Uses the ports of scripts/localnet.sh, so stop a running localnet first or set PORT_OFFSET.

    scripts/e2e.py [failures] [congestion] [divergence] [split] [membership]     default: all
"""

import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from testkit import *

ROOT = Path(__file__).resolve().parent.parent

env = dict(os.environ, PROFILE=os.environ.get("PROFILE", "debug"))
# Faster rounds than the default give a longer history in less time.
ROUND_ARGS = env["EXTRA_ARGS"] = "--mysticeti.min-round-interval-ms 30"
ports.update({node: 8545 + int(env.get("PORT_OFFSET", 0)) + node for node in NODES})


def localnet(*args):
    command = [str(ROOT / "scripts/localnet.sh"), *map(str, args)]
    subprocess.run(command, env=env, check=True, stdout=subprocess.DEVNULL)


def step(title):
    print(f"[{time.time() - began:5.1f}s] {title}", flush=True)


def failures():
    everyone = list(NODES)
    step("start network")
    localnet("start", VALIDATORS, OBSERVERS)
    wait_progress_when_up(everyone)

    step("transfers through every node")
    transfer(200, everyone)
    check_agreement(everyone)

    step("kill -9 one validator, the others continue")
    localnet("stop-node", 3, "KILL")
    alive = [0, 1, 2, 4]
    transfer(60, alive)
    wait_progress(alive)

    step("restart it, it catches up")
    localnet("start-node", 3)
    wait_progress_when_up([3])
    transfer(40, everyone)
    check_agreement(everyone)

    step("an ordinary restart, it reconnects within seconds")
    localnet("stop-node", 3)
    localnet("start-node", 3)
    wait_progress_when_up([3])
    wait("node3 to connect to everyone",
         lambda: rpc(3, "mysticeti_status")["consensusPeers"] == len(everyone) - 1, timeout=8)

    step("two of four validators down: the chain halts without forking")
    localnet("stop-node", 2, "KILL")
    localnet("stop-node", 3, "KILL")
    time.sleep(2)
    halted = commits(0)
    time.sleep(2)
    assert commits(0) == halted, "committed without a quorum"
    localnet("start-node", 2)
    localnet("start-node", 3)
    wait_progress_when_up(everyone)

    step("kill -9 everything at once, restart")
    before = [rpc(node, "eth_getBlockByNumber", "latest", False) for node in everyone]
    with ThreadPoolExecutor(len(everyone)) as pool:
        list(pool.map(lambda node: localnet("stop-node", node, "KILL"), everyone))
    localnet("start")
    wait_progress_when_up(everyone)
    transfer(40, everyone)
    for block in before:
        assert rpc(0, "eth_getBlockByNumber", block["number"], False)["hash"] == block["hash"]
    check_agreement(everyone)

    step("wipe an observer's data, it replays the chain from genesis")
    localnet("stop-node", 4)
    shutil.rmtree(Path(env["LOCALNET_DIR"]) / "node4/data")
    localnet("start-node", 4)
    target = commits(0)
    wait("node4 to sync", lambda: commits(4) >= target)
    check_agreement(everyone)

    step("a validator loses its consensus database, but not its EVM state")
    # Longer than the window in which sync may run ahead of execution.
    wait("a long history", lambda: commits(0) > 400, timeout=60)
    localnet("stop-node", 3)
    (Path(env["LOCALNET_DIR"]) / "node3/data/mysticeti/epoch-0.redb").unlink()
    localnet("start-node", 3)
    target = commits(0)
    wait("node3 to sync", lambda: commits(3) >= target)
    transfer(40, everyone)
    check_agreement(everyone)


def congestion():
    """Blocks hold four transfers, so commits are split and the base fee outgrows the offers."""
    everyone = list(NODES)
    step("tiny block gas limit")
    env["TESTNET_ARGS"] = "--gas-limit 100000"
    localnet("start", VALIDATORS, OBSERVERS)
    del env["TESTNET_ARGS"]
    wait_progress_when_up(everyone)
    transfer(80, everyone)
    height = check_agreement(everyone)
    blocks = [rpc(0, "eth_getBlockByNumber", hex(n), False) for n in range(1, height + 1)]
    commits_of_blocks = [block["parentBeaconBlockRoot"] for block in blocks]
    assert len(set(commits_of_blocks)) < len(commits_of_blocks), "no commit was split"
    fees = [int(block["baseFeePerGas"], 16) for block in blocks]
    peak = max(fees)
    print(f"    base fee went from {fees[0]} to {peak} wei")
    wait("base fee to fall without transactions",
         lambda: int(rpc(0, "eth_getBlockByNumber", "latest", False)["baseFeePerGas"], 16) < peak / 2)


def data(node):
    return Path(env["LOCALNET_DIR"]) / f"node{node}"


def make_stale(nodes):
    """These nodes "missed" the Osaka upgrade, so their EVM lacks the CLZ instruction."""
    genesis = json.loads((Path(env["LOCALNET_DIR"]) / "genesis.json").read_text())
    del genesis["config"]["osakaTime"]
    for node in nodes:
        (data(node) / "genesis.json").write_text(json.dumps(genesis))


def repair(node):
    """The recovery that the README describes: keep the consensus database only."""
    (data(node) / "genesis.json").unlink()
    for path in (data(node) / "data").iterdir():
        if path.name != "mysticeti":
            shutil.rmtree(path) if path.is_dir() else path.unlink()


def use_clz():
    raw = subprocess.run(
        ["cast", "mktx", "--private-key", KEYS[0], "--nonce", str(nonces[0]), "--chain", str(CHAIN_ID),
         "--gas-limit", "100000", "--gas-price", "5gwei", "--priority-gas-price", "1gwei",
         "--create", "0x60011e5000"],  # PUSH1 1, CLZ, POP, STOP
        check=True, capture_output=True, text=True).stdout.strip()
    nonces[0] += 1
    return rpc(0, "eth_sendRawTransaction", raw)


def is_running(node):
    pid = (data(node) / "pid").read_text().strip()
    return subprocess.run(["ps", "-p", pid], stdout=subprocess.DEVNULL).returncode == 0


def wait_halted(node):
    wait(f"node{node} to stop", lambda: not is_running(node))
    # Only what it logged since it was last started.
    log = (data(node) / "log").read_text().rsplit("Resuming execution", 1)[-1]
    assert "EVM state differs from that of too many validators" in log, log[-2000:]


def divergence():
    everyone, healthy = list(NODES), [0, 1, 2, 4]
    step("one of four validators missed a hardfork")
    localnet("create", VALIDATORS, OBSERVERS)
    make_stale([3])
    localnet("start")
    wait_progress_when_up(everyone)
    transfer(40, everyone)
    wait_attested(everyone, check_agreement(everyone))
    for node in everyone:
        assert rpc(node, "mysticeti_status")["contradictingValidators"] == []

    step("a transaction makes it diverge: it stops, the others continue")
    tx = use_clz()
    receipt = wait("CLZ receipt", lambda: rpc(0, "eth_getTransactionReceipt", tx))
    assert receipt["status"] == "0x1", receipt
    wait_halted(3)
    for node in healthy:
        wait(f"node{node} to notice",
             lambda: rpc(node, "mysticeti_status")["contradictingValidators"] == [3])
    transfer(40, healthy)
    wait_attested(healthy, check_agreement(healthy))

    step("restarting it does not help")
    localnet("start-node", 3)
    wait_halted(3)

    step("repair it, it executes the chain again and rejoins")
    repair(3)
    localnet("start-node", 3)
    wait_progress_when_up([3])
    target = commits(0)
    wait("node3 to sync", lambda: commits(3) >= target)
    transfer(40, everyone)
    wait_attested(everyone, check_agreement(everyone))
    for node in everyone:
        assert rpc(node, "mysticeti_status")["contradictingValidators"] == []


def split():
    everyone = list(NODES)
    step("two of four validators missed a hardfork: nobody can be sure, the chain stops")
    localnet("create", VALIDATORS, OBSERVERS)
    make_stale([2, 3])
    localnet("start")
    wait_progress_when_up(everyone)
    transfer(40, everyone)
    wait_attested(everyone, check_agreement(everyone))
    last = commits(0)
    use_clz()
    # Whoever sees two contradicting votes stops. If two nodes stop before the votes that would
    # stop the others are committed, those remain without a quorum.
    wait("two nodes to stop", lambda: sum(map(is_running, VALIDATOR_NODES)) <= 2)
    time.sleep(2)
    running = [node for node in everyone if is_running(node)]
    before = [commits(node) for node in running]
    time.sleep(2)
    assert [commits(node) for node in running] == before, "still committing"
    for node in everyone:
        if node in running:
            localnet("stop-node", node)
        else:
            wait_halted(node)

    for node in [2, 3]:
        repair(node)
    if not running:
        step("repair both: the wrong votes in the history still stop everyone")
        localnet("start")
        for node in everyone:
            wait_halted(node)

    step("both repaired, continue after agreeing to ignore the old votes")
    until = last + 200
    env["EXTRA_ARGS"] = f"{ROUND_ARGS} --mysticeti.ignore-state-votes-until {until}"
    localnet("start")
    wait_progress_when_up(everyone)
    transfer(40, everyone)
    wait(f"commit {until}", lambda: commits(0) > until, timeout=60)
    wait_attested(everyone, head(0))
    check_agreement(everyone)
    env["EXTRA_ARGS"] = ROUND_ARGS


def membership():
    """Nodes 0 to 3 are validators, 4 is an observer, 5 has a key but is not a validator yet."""
    everyone = [0, 1, 2, 3, 4, 5]
    ports[5] = ports[0] + 5
    step("start network with a candidate")
    env["TESTNET_ARGS"] = "--candidates 1"
    localnet("start", VALIDATORS, OBSERVERS)
    del env["TESTNET_ARGS"]
    wait_progress_when_up(everyone)
    read = lambda node, name: (data(node) / name).read_text().strip()
    operator = {node: read(node, "operator.key") for node in [0, 1, 2, 3, 5]}
    operator = {node: key if key.startswith("0x") else "0x" + key for node, key in operator.items()}
    validator = {node: json.loads(read(node, "validator.json")) for node in operator}
    keys = lambda node: [v["publicKey"] for v in rpc(node, "mysticeti_committee")]
    authority = lambda node: rpc(node, "mysticeti_status")["authority"]
    assert authority(5) is None

    step("two of four votes are not enough")
    approve([operator[0], operator[1]], [validator[5]])
    transfer(20, everyone)
    wait_progress(everyone, 20)
    assert epoch(0) == 0

    step("the third vote adds the candidate")
    approve([operator[2]], [validator[5]])
    wait_epoch(everyone, 1)
    for node in everyone:
        assert keys(node) == [validator[i]["publicKey"] for i in [0, 1, 2, 3, 5]]
    assert authority(5) == 4
    wait_progress(everyone)
    transfer(40, everyone)
    wait_attested(everyone, check_agreement(everyone))

    step("it really takes part: with node 3 down, four of five are needed")
    localnet("stop-node", 3, "KILL")
    alive = [0, 1, 2, 4, 5]
    transfer(20, alive)
    wait_progress(alive)

    localnet("start-node", 3)
    wait_progress_when_up([3])

    step("replace the key of node 1, which misses the change")
    localnet("stop-node", 1)
    # Only the generator can derive public keys here, so take a key pair from an unused network.
    spare = Path(env["LOCALNET_DIR"]).with_name("spare")
    subprocess.run([str(ROOT / "scripts/localnet.sh"), "create", "1"], check=True,
                   env=dict(env, LOCALNET_DIR=str(spare)), stdout=subprocess.DEVNULL)
    old = validator[1]
    new = dict(old, publicKey=json.loads((spare / "node0/validator.json").read_text())["publicKey"])
    shutil.copy(spare / "node0/validator.key", data(1) / "validator.key")
    approve([operator[i] for i in [0, 2, 3, 5]], [dict(old, stake=0), new])
    wait_epoch([0, 2, 3, 4, 5], 2)
    localnet("start-node", 1)
    wait_progress_when_up([1])
    wait_epoch([1], 2)
    assert authority(1) == 4 and old["publicKey"] not in keys(0)
    transfer(40, everyone)
    wait_attested(everyone, check_agreement(everyone))

    step("kill -9 everything around the change that removes node 0")
    approve([operator[i] for i in [1, 2, 3, 5]], [dict(validator[0], stake=0)])
    delay = random.uniform(0, 0.5)
    time.sleep(delay)
    with ThreadPoolExecutor(len(everyone)) as pool:
        list(pool.map(lambda node: localnet("stop-node", node, "KILL"), everyone))
    entered = [(data(node) / "log").read_text().count("Validator set changed epoch=3") for node in everyone]
    print(f"    killed {delay:.2f}s after the votes, epoch 3 had started on {sum(entered)} of 6 nodes")
    localnet("start")
    for node in everyone:
        wait(f"node{node}", lambda: rpc(node, "mysticeti_status"))
    wait_progress(everyone)
    if epoch(0) == 2:
        # The votes were lost with the transaction pools.
        approve([operator[i] for i in [1, 2, 3, 5]], [dict(validator[0], stake=0)])
    wait_epoch(everyone, 3)
    assert authority(0) is None and len(keys(0)) == 4
    transfer(40, everyone)
    wait_attested(everyone, check_agreement(everyone))

    step("the removed validator is not needed any more")
    localnet("stop-node", 0)
    ports[0], first = ports[1], ports[0]  # approve() and others talk to node 0 by default.
    wait_progress([1, 2, 3, 4, 5])
    ports[0] = first
    localnet("start-node", 0)
    wait_progress_when_up([0])

    step("a wiped observer follows the chain through all epochs")
    localnet("stop-node", 4)
    shutil.rmtree(data(4) / "data")
    localnet("start-node", 4)
    wait_epoch([4], 3)
    target = commits(1)
    wait("node4 to sync", lambda: commits(4) >= target)
    transfer(20, everyone)
    wait_attested(everyone, check_agreement(everyone))


scenarios = {scenario.__name__: scenario for scenario in [failures, congestion, divergence, split, membership]}
selected = [scenarios[name] for name in sys.argv[1:]] or list(scenarios.values())
began = time.time()
workdir = Path(tempfile.mkdtemp(prefix="rethticeti-e2e-"))
try:
    for scenario in selected:
        nonces[:] = [0] * len(KEYS)
        env["LOCALNET_DIR"] = str(workdir / scenario.__name__)
        scenario()
        localnet("stop")
        for log in Path(env["LOCALNET_DIR"]).glob("node*/log"):
            expected = "EVM state differs from that of too many validators"
            panics = [line for line in log.read_text().splitlines()
                      if "Critical task" in line and expected not in line
                      # Other tasks may notice that the process is exiting because of the above.
                      and "it is being shutdown" not in line]
            assert not panics, f"{log}: {panics[0]}"
except BaseException:
    print(f"FAILED, logs are in {workdir}", file=sys.stderr)
    raise
else:
    step("all checks passed")
    subprocess.run([str(ROOT / "scripts/localnet.sh"), "stop"], env=env, stdout=subprocess.DEVNULL)
    shutil.rmtree(workdir)
finally:
    subprocess.run([str(ROOT / "scripts/localnet.sh"), "stop"], env=env, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL)
