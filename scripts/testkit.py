"""What the end-to-end tests share: JSON-RPC access, transactions and consistency checks."""

import json
import subprocess
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

VALIDATORS, OBSERVERS = 4, 1
NODES = range(VALIDATORS + OBSERVERS)
VALIDATOR_NODES = NODES[:VALIDATORS]
CHAIN_ID = 7357
# Publicly known development keys, funded in the test genesis.
KEYS = [
    "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d",
    "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a",
    "0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a6",
]
SINK = "0x00000000000000000000000000000000c0ffee00"

# JSON-RPC port on localhost by node. Set by the test.
ports = {}
nonces = [0] * len(KEYS)


def rpc(node, method, *params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    headers = {"content-type": "application/json"}
    request = urllib.request.Request(f"http://127.0.0.1:{ports[node]}", body, headers)
    with urllib.request.urlopen(request, timeout=10) as response:
        reply = json.load(response)
    if "error" in reply:
        raise RuntimeError(f"{method} on node{node}: {reply['error']}")
    return reply["result"]


def wait(what, condition, timeout=30):
    deadline = time.time() + timeout
    while True:
        try:
            if result := condition():
                return result
        except OSError:
            pass  # Node is not up yet.
        if time.time() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.1)


def commits(node):
    return rpc(node, "mysticeti_status")["lastExecutedCommit"]


def wait_progress(nodes, count=5):
    start = {node: commits(node) for node in nodes}
    for node in nodes:
        wait(f"node{node} to commit", lambda: commits(node) >= start[node] + count)


def sign(job):
    key, nonce, value = job
    return subprocess.run(
        ["cast", "mktx", SINK, "--value", str(value), "--private-key", KEYS[key], "--nonce", str(nonce),
         "--chain", str(CHAIN_ID), "--gas-limit", "21000", "--gas-price", "5gwei",
         "--priority-gas-price", "1gwei"],
        check=True, capture_output=True, text=True).stdout.strip()


def transfer(count, nodes):
    """Sends transfers through `nodes` and waits until every one of `nodes` executed them."""
    jobs = []
    for i in range(count):
        key = i % len(KEYS)
        jobs.append((key, nonces[key], i + 1))
        nonces[key] += 1
    def send_all(key):  # Each sender sticks to one node, like a wallet would, and to nonce order.
        node = nodes[key % len(nodes)]
        return [rpc(node, "eth_sendRawTransaction", raw[i]) for i in range(key, count, len(KEYS))]

    def confirm(job):
        node, tx = job
        receipt = wait(f"{tx} on node{node}", lambda: rpc(node, "eth_getTransactionReceipt", tx))
        assert receipt["status"] == "0x1", receipt

    with ThreadPoolExecutor(16) as pool:
        raw = list(pool.map(sign, jobs))
        started = time.time()
        hashes = [tx for sent in pool.map(send_all, range(len(KEYS))) for tx in sent]
        list(pool.map(confirm, [(node, tx) for tx in hashes for node in nodes]))
    print(f"    {count} transfers everywhere after {time.time() - started:.1f}s")


def check_agreement(nodes):
    """All nodes have the same EVM chain, and it matches the commits."""
    height = min(int(rpc(node, "eth_blockNumber"), 16) for node in nodes)
    previous, timestamp = (0, 0), 0
    for number in range(1, height + 1):
        blocks = [rpc(node, "eth_getBlockByNumber", hex(number), False) for node in nodes]
        assert len({block["hash"] for block in blocks}) == 1, f"fork at block {number}"
        block = blocks[0]
        extra = bytes.fromhex(block["extraData"][2:])
        cursor = (int.from_bytes(extra[:8], "big"), int.from_bytes(extra[8:], "big"))
        assert cursor > previous, f"cursor went from {previous} to {cursor}"
        assert int(block["timestamp"], 16) >= timestamp
        previous, timestamp = cursor, int(block["timestamp"], 16)
        for node in nodes:
            digest = rpc(node, "mysticeti_getCommit", cursor[0])["digest"]
            assert digest == block["parentBeaconBlockRoot"], f"block {number} vs commit {cursor[0]}"
    balances = {rpc(node, "eth_getBalance", SINK, hex(height)) for node in nodes}
    assert len(balances) == 1
    print(f"    {len(nodes)} nodes agree on {height} blocks")
    return height


VALIDATOR_SET = "0x4d79737469636574690000000000000000000001"


def approve(operator_keys, changes, node=0):
    """Votes for changes of the validator set. `changes` has the format of validator.json."""
    version = int(rpc(node, "eth_call", {"to": VALIDATOR_SET, "data": "0x54fd4d50"}, "latest"), 16)
    changes = ",".join("({publicKey},{operator},{stake},{feeRecipient})".format(**c) for c in changes)
    for key in operator_keys:
        subprocess.run(
            ["cast", "send", "--rpc-url", f"http://127.0.0.1:{ports[node]}", "--private-key", key, "--async",
             "--gas-limit", "2000000", VALIDATOR_SET,
             "approve(uint256,(bytes32,address,uint64,address)[])", str(version), f"[{changes}]"],
            check=True, capture_output=True)


def epoch(node):
    return rpc(node, "mysticeti_status")["epoch"]


def wait_epoch(nodes, number):
    for node in nodes:
        wait(f"node{node} to enter epoch {number}", lambda: epoch(node) == number)


def attested(node):
    return rpc(node, "mysticeti_status")["attestedBlock"] or 0


def finalized(node):
    block = rpc(node, "eth_getBlockByNumber", "finalized", False)
    return int(block["number"], 16) if block else 0


def wait_attested(nodes, height):
    for node in nodes:
        wait(f"node{node} to see block {height} attested", lambda: attested(node) >= height)
        wait(f"node{node} to finalize block {height}", lambda: finalized(node) >= height)


def head(node):
    return int(rpc(node, "eth_blockNumber"), 16)


def wait_progress_when_up(nodes):
    for node in nodes:
        wait(f"node{node} RPC", lambda: rpc(node, "mysticeti_status"))
    wait_progress(nodes)
