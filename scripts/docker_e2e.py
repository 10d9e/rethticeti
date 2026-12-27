#!/usr/bin/env python3
"""End-to-end tests against the containers of compose.yaml.

In contrast to scripts/e2e.py, every node has its own network stack, so these tests can partition
the network, freeze nodes and add latency. Needs Docker and foundry's `cast`.

    scripts/docker_e2e.py                      all tests; builds the image first
    scripts/docker_e2e.py -k partition         tests with "partition" in the name
    KEEP=1 scripts/docker_e2e.py               do not remove the network afterwards
    FIRST_PORT=20000 scripts/docker_e2e.py     use JSON-RPC ports 20000 to 20004 instead of 18545 to 18549

Runs next to a network started with `docker compose up`, using a project name of its own.
"""

import json
import os
import subprocess
import sys
import time
import unittest
from pathlib import Path

from testkit import *

ROOT = Path(__file__).resolve().parent.parent
PROJECT = "rethticeti-e2e"
FIRST_PORT = int(os.environ.get("FIRST_PORT", 18545))
EVERYONE = list(NODES)
env = dict(os.environ, NODE_ARGS="--mysticeti.min-round-interval-ms 50", NETWORK_DELAY="")


def docker(*args, check=True):
    result = subprocess.run(["docker", *map(str, args)], cwd=ROOT, env=env, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f"docker {' '.join(map(str, args))}: {result.stderr.strip()}")
    return result.stdout.strip()


def compose(*args):
    return docker("compose", "-p", PROJECT, *args)


def container(node):
    return f"{PROJECT}-node{node}-1"


def up():
    compose("up", "--detach", "--no-build", "--wait", "--wait-timeout", 90)
    wait_progress_when_up(EVERYONE)


def disconnect(node):
    docker("network", "disconnect", f"{PROJECT}_default", container(node))


def connect(node):
    docker("network", "connect", "--alias", f"node{node}", f"{PROJECT}_default", container(node))


def netem(node, *rule):
    """Changes how packets leave a node, or resets it if there is no `rule`."""
    if rule:
        docker("exec", container(node), "tc", "qdisc", "replace", "dev", "eth0", "root", "netem", *rule)
    else:
        docker("exec", container(node), "tc", "qdisc", "del", "dev", "eth0", "root", check=False)


def commits_inside(node):
    """Like `commits`, but works for nodes that are cut off from the network."""
    reply = docker("exec", container(node), "curl", "-s", "http://127.0.0.1:8545",
                   "-H", "content-type: application/json",
                   "-d", '{"jsonrpc":"2.0","id":1,"method":"mysticeti_status","params":[]}')
    return json.loads(reply)["result"]["lastExecutedCommit"]


def catch_up(node):
    target = commits(0)
    wait(f"node{node} to catch up", lambda: commits(node) >= target, timeout=60)


def assert_halted(node):
    time.sleep(3)  # Whatever was in flight arrives.
    before = commits_inside(node)
    time.sleep(3)
    assert commits_inside(node) == before, f"node{node} committed without a quorum"


def setUpModule():
    print("building image", file=sys.stderr, flush=True)
    subprocess.run(["docker", "compose", "build", "--quiet", "genesis"], cwd=ROOT, check=True)
    compose("down", "--volumes", "--remove-orphans")  # Left over from an aborted run.
    if not os.environ.get("KEEP"):
        # Unlike tearDownModule, this also runs if starting the network fails.
        unittest.addModuleCleanup(compose, "down", "--volumes")
    for node in NODES:
        ports[node] = FIRST_PORT + node
        env[f"RPC_PORT_{node}"] = str(ports[node])
    up()


class NetworkTest(unittest.TestCase):
    def setUp(self):
        for node in EVERYONE:
            wait(f"node{node}", lambda: rpc(node, "mysticeti_status"))

    def tearDown(self):
        """Every test leaves a healthy network behind that agrees on everything."""
        if self._outcome.success:
            transfer(20, EVERYONE)
            wait_attested(EVERYONE, check_agreement(EVERYONE))
            for node in EVERYONE:
                self.assertEqual(rpc(node, "mysticeti_status")["contradictingValidators"], [])
        else:
            for line in compose("logs", "--no-color", "--tail", "15").splitlines():
                print(line, file=sys.stderr)

    def test_transfers_through_every_node(self):
        transfer(200, EVERYONE)

    def test_transactions_through_the_observer_only(self):
        transfer(20, [4])

    def test_contract(self):
        # Constructor: SSTORE(0, 42), LOG0(0, 0). Code: returns SLOAD(0).
        code = "0x602a600055" + "60006000a0" + "600b8060156000396000f3" + "60005460005260206000f3"
        raw = subprocess.run(
            ["cast", "mktx", "--private-key", KEYS[0], "--nonce", str(nonces[0]), "--chain", str(CHAIN_ID),
             "--gas-limit", "200000", "--gas-price", "5gwei", "--priority-gas-price", "1gwei", "--create", code],
            check=True, capture_output=True, text=True).stdout.strip()
        nonces[0] += 1
        tx = rpc(1, "eth_sendRawTransaction", raw)
        for node in EVERYONE:
            receipt = wait("receipt", lambda: rpc(node, "eth_getTransactionReceipt", tx))
            self.assertEqual((receipt["status"], len(receipt["logs"])), ("0x1", 1))
            call = {"to": receipt["contractAddress"]}
            self.assertEqual(int(rpc(node, "eth_call", call, "latest"), 16), 42)

    def test_crashed_validator(self):
        docker("kill", container(3))
        transfer(40, [0, 1, 2, 4])
        up()
        catch_up(3)

    def test_isolated_validator(self):
        disconnect(3)
        try:
            transfer(40, [0, 1, 2, 4])
            assert_halted(3)
            wait_progress([0, 1, 2, 4])
        finally:
            connect(3)
        catch_up(3)

    def test_partition_without_quorum(self):
        head_before = rpc(0, "eth_getBlockByNumber", "latest", False)
        disconnect(2)
        disconnect(3)
        try:
            for node in [0, 2, 3]:
                assert_halted(node)
        finally:
            # In this order they usually get each other's previous address.
            connect(3)
            connect(2)
        # The old connections look alive to TCP, so nodes have to notice themselves that they are
        # not. Without that it takes more than a minute.
        target = commits_inside(0) + 5
        for node in EVERYONE:
            wait(f"node{node} to continue", lambda: commits_inside(node) >= target, timeout=45)
        wait_progress(EVERYONE)
        block = rpc(3, "eth_getBlockByNumber", head_before["number"], False)
        self.assertEqual(block["hash"], head_before["hash"])

    def test_frozen_validator(self):
        docker("pause", container(2))
        try:
            transfer(40, [0, 1, 3, 4])
            time.sleep(3)
        finally:
            docker("unpause", container(2))
        catch_up(2)

    def test_restart_keeps_the_chain(self):
        before = rpc(0, "eth_getBlockByNumber", "latest", False)
        # New containers with new IP addresses, but the same volumes.
        compose("down")
        up()
        for node in EVERYONE:
            block = rpc(node, "eth_getBlockByNumber", before["number"], False)
            self.assertEqual(block["hash"], before["hash"])

    def test_new_observer(self):
        compose("rm", "--stop", "--force", "node4")
        docker("volume", "rm", f"{PROJECT}_node4")
        up()
        catch_up(4)

    def test_simultaneous_start_with_latency(self):
        """Nodes that dial each other at the same time must not keep each other from connecting."""
        compose("down")
        env["NETWORK_DELAY"] = "50ms 5ms"
        started = time.time()
        try:
            up()
            for node in EVERYONE:
                wait(f"node{node} to connect to everyone",
                     lambda: rpc(node, "mysticeti_status")["consensusPeers"] == len(EVERYONE) - 1)
            # Takes about 5 seconds. If connecting depends on luck, it takes more than a minute.
            self.assertLess(time.time() - started, 40)
        finally:
            env["NETWORK_DELAY"] = ""
            for node in EVERYONE:
                netem(node)

    def test_wide_area_network(self):
        """Round trips of 100 ± 20 ms and 1% packet loss between all nodes."""
        for node in EVERYONE:
            netem(node, "delay", "50ms", "10ms", "loss", "1%")
        try:
            wait_progress(EVERYONE, 20)
            transfer(40, EVERYONE)
        finally:
            for node in EVERYONE:
                netem(node)


if __name__ == "__main__":
    unittest.main(verbosity=2)
