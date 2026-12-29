"""Drive native DeltaDB processes through log replacement and crash cuts."""
import argparse
import contextlib
import itertools
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
import time

from e2e_live_test import NodeProc, crc32c, send_raft_frame, wait_leader
from live_catchup_test import check_info, connect, reserve_ports


@contextlib.contextmanager
def isolated(binary, data):
    pg, resp, raft, missing = reserve_ports(4)
    node = NodeProc(binary, str(data), pg, resp, raft, 4, [missing])
    try:
        yield node
    finally:
        node.kill()


def populate(node, matching):
    # Only the first entry has been announced committed. The last three
    # might be committed elsewhere. They must survive a matching snapshot.
    prev_term = 0
    for index, key in enumerate(b"abcd", 1):
        term = 1 if matching or index == 1 else 2
        data = struct.pack("<Q", term) + bytes([5, 1, key, key])
        assert send_raft_frame(node.raft_port, 2, 11, 2, index-1, prev_term, 1, data) == 1
        prev_term = term


def check_state(node, committed, durable):
    with connect(node) as client:
        state = client.info()
        check_info(state)
        assert state["published_lsn"] == committed and state["durable_lsn"] == durable, state
        assert client.cmd("MGET", "a", "b", "c", "d") == [
            k if i < committed else None for i, k in enumerate("abcd")], state


def marker(term):
    head = struct.pack("<QQQ", 1, 3, term)
    return head + struct.pack("<I", crc32c(head))


def ballot_order(binary, root):
    # A campaign starts after its last log term. An impossible request
    # must neither consume the vote nor advance the durable term.
    path = root / "ballot-order"
    with isolated(binary, path) as node:
        with connect(node) as client:
            before = client.info()["term"]
        assert send_raft_frame(node.raft_port, 1, 40, 2, 1, 40, 0, b"") == 0
        assert send_raft_frame(node.raft_port, 1, 41, 2, 1, 42, 0, b"") == 0
        with connect(node) as client:
            assert client.info()["term"] == before
    with isolated(binary, path) as node:
        assert send_raft_frame(node.raft_port, 1, 40, 3, 0, 0, 0, b"") == 1
        # Only a leader may now append an entry tagged with term 40.
        data = struct.pack("<Q", 40) + bytes([5, 1, 97, 97])
        assert send_raft_frame(node.raft_port, 2, 40, 3, 0, 0, 1, data) == 1
    with isolated(binary, path) as node:
        assert send_raft_frame(node.raft_port, 1, 41, 2, 2, 41, 0, b"") == 0
        assert send_raft_frame(node.raft_port, 1, 41, 3, 1, 40, 0, b"") == 1
        check_state(node, 1, 1)
    print("same-term ballots rejected across restart and same-term appends accepted")


def reordered_replies(binary, root):
    # These are independently delayed transmissions from the same leader.
    # The competing candidate lacks both entries. Exhaust the delivery order
    # at one replica and redeliver every message, including after a crash.
    requests = [
        (2, 11, 2, 0, 0, 0, struct.pack("<Q", 11) + bytes([5, 1, 97, 97])),
        (2, 11, 2, 1, 11, 1, struct.pack("<Q", 11) + bytes([5, 1, 98, 98])),
        (2, 11, 2, 2, 11, 2, b""),
        (1, 12, 3, 0, 0, 0, b""),
    ]
    schedules = 0
    for order in itertools.permutations(range(len(requests))):
        path = root / f"ordered{schedules}"
        committed = durable = 0
        fenced = False
        with isolated(binary, path) as node:
            for i in order:
                if i == 3:
                    fenced = True
                    expected = durable == 0
                else:
                    expected = not fenced and durable >= i
                    if expected:
                        durable = max(durable, min(i+1, 2))
                        committed = max(committed, i)
                for _ in range(2):
                    actual = send_raft_frame(node.raft_port, *requests[i])
                    assert actual == expected, (order, i, actual, expected)
                check_state(node, committed, durable)
        with isolated(binary, path) as node:
            for i in reversed(order):
                actual = send_raft_frame(node.raft_port, *requests[i])
                assert actual == (i == 3 and durable == 0), (order, i, actual)
            check_state(node, committed, durable)
        schedules += 1
    assert schedules == 24
    print(schedules, "message permutations, duplicates and delayed replies across restart passed")


def snapshot_cuts(binary, root):
    donor = root / "donor"
    source = NodeProc(binary, str(donor), *reserve_ports(2))
    try:
        with connect(source) as client:
            for k in "abc":
                assert client.cmd("SET", k, k) == "OK"
            assert client.cmd("SAVE") == "OK"
    finally:
        source.kill()
    payload = (donor / "state.snap").read_bytes()[32:]
    matching = root / "matching"
    with isolated(binary, matching) as node:
        populate(node, True)
        check_state(node, 1, 4)
        assert send_raft_frame(node.raft_port, 3, 11, 2, 3, 1, 3, payload) == 1
        check_state(node, 3, 4)
    with isolated(binary, matching) as node:
        check_state(node, 3, 4)
        assert send_raft_frame(node.raft_port, 2, 12, 3, 4, 1, 4, b"") == 1
        check_state(node, 4, 4)

    old = root / "old"
    with isolated(binary, old) as node:
        populate(node, False)
        check_state(node, 1, 4)
    # Reconstruct the exact on-disk states on either side of each rename
    # and truncate. Restart twice to check recovery itself is idempotent.
    for phase in ("prepared", "written", "published", "truncated", "complete"):
        data = root / phase
        shutil.copytree(old, data)
        if phase != "complete":
            (data / "raft_install.dat").write_bytes(marker(1))
        if phase != "prepared":
            shutil.copyfile(donor / "state.snap", data / "state.snap")
        installed = phase in ("published", "truncated", "complete")
        if installed:
            shutil.copyfile(donor / "checkpoint.ref", data / "checkpoint.ref")
        if phase in ("truncated", "complete"):
            (data / "active.wal").write_bytes(b"")
        for _ in range(2):
            with isolated(binary, data) as node:
                check_state(node, 3 if installed else 1, 3 if installed else 4)
        assert phase == "complete" or (data / "raft_install.dat").stat().st_size == 0
    # A valid file for the wrong term must not authorize truncation.
    damaged = root / "wrong-term"
    shutil.copytree(old, damaged)
    for name in ("checkpoint.ref", "state.snap"):
        shutil.copyfile(donor / name, damaged / name)
    # The fourth case is a stale install record alongside a newer saved commit.
    for intent in (marker(2), marker(1)[:-1], marker(1)[:-1]+bytes([marker(1)[-1] ^ 1]), marker(1)):
        if intent == marker(1):
            saved = struct.pack("<Q", 4)
            (damaged / "raft_commit.dat").write_bytes(saved + struct.pack("<I", crc32c(saved)))
        (damaged / "raft_install.dat").write_bytes(intent)
        raft, peer = reserve_ports(2)
        result = subprocess.run([binary, "--data", str(damaged), "--raft", f"127.0.0.1:{raft}",
                                 "--peers", f"127.0.0.1:{peer}"], timeout=5, capture_output=True)
        assert result.returncode == 1 and b"damaged" in result.stderr, result
        assert (damaged / "active.wal").read_bytes() == (old / "active.wal").read_bytes()
    with isolated(binary, old) as node:
        assert send_raft_frame(node.raft_port, 3, 12, 2, 3, 1, 3, payload) == 1
        check_state(node, 3, 3)
    with isolated(binary, old) as node:
        check_state(node, 3, 3)
    print("matched suffix, conflicting replacement, five restart cuts and four inconsistent intents passed")


def rotate(binary, root, count, rounds, writes):
    ports = reserve_ports(3*count)
    nodes = [None]*count
    expected = {}
    terms = []

    def start(i):
        peers = [ports[3*j+2] for j in range(count) if i != j]
        nodes[i] = NodeProc(binary, str(root / f"peer{i}"), *ports[3*i:3*i+3],
                            i+1, peers, extra=("--raft-batch", "4"))

    def confirm(node, term, target):
        deadline = time.monotonic()+25
        with connect(node) as client:
            while True:
                info = client.info()
                check_info(info)
                if info["term"] >= term and info["published_lsn"] >= target:
                    break
                assert time.monotonic() < deadline, info
                time.sleep(0.015)
            keys = list(expected)
            for j in range(0, len(keys), 16):
                group = keys[j:j+16]
                assert client.cmd("MGET", *group) == [expected[k] for k in group], (node.node_id, info, j)

    try:
        for i in range(count):
            start(i)
        leader, state = wait_leader(nodes)
        for epoch in range(rounds):
            terms.append(state["term"])
            with connect(leader) as client:
                for j in range(writes):
                    key, value = f"k{epoch}-{j}", f"v{epoch}-{j}"
                    assert client.cmd("SET", key, value) == "OK"
                    expected[key] = value
                if epoch % 2 == 0:
                    assert client.cmd("SAVE") == "OK"
                target = client.info()["published_lsn"]
                assert target >= len(expected)
            for node in nodes:
                confirm(node, terms[-1], target)
            # Keep exactly a majority alive. The next commit must include
            # every survivor, including at least one previous voter.
            down = [leader.node_id-1]
            if count == 5:
                down.append((down[0]+1) % count)
            for i in down:
                nodes[i].kill()
            leader, state = wait_leader(nodes, timeout=12)
            assert state["term"] > terms[-1], state
            confirm(leader, state["term"], target+1)
            with connect(leader) as client:
                key = f"after{epoch}"
                assert client.cmd("SET", key, "ok") == "OK"
                expected[key] = "ok"
                target = client.info()["published_lsn"]
                assert target >= len(expected)
            for i in down:
                start(i)
            for node in nodes:
                confirm(node, state["term"], target)
        print(count, "nodes,", rounds, "failovers,", len(expected), "keys on every node, terms", terms+[state["term"]])
    finally:
        for node in nodes:
            if node:
                node.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--writes", type=int, default=24)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        snapshot_cuts(args.binary, Path(tmp))
        ballot_order(args.binary, Path(tmp))
        reordered_replies(args.binary, Path(tmp))
    for n in (3, 5):
        with tempfile.TemporaryDirectory() as tmp:
            rotate(args.binary, Path(tmp), n, args.rounds, args.writes)
