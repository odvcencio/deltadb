"""Run real deltadbd processes with a lagging minority and separate WALs."""

import argparse
import contextlib
import os
import socket
import tempfile
import time

from e2e_live_test import NodeProc, PgClient, RespClient, wait_leader


def reserve_ports(count):
    with contextlib.ExitStack() as stack:
        result = []
        for _ in range(count):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            result.append(sock.getsockname()[1])
        return result


def connect(node):
    return contextlib.closing(RespClient(node.resp_port))


def check_info(state):
    assert state["published_lsn"] <= state["replicated_lsn"] <= state["durable_lsn"] <= state["append_lsn"], state


def catchup(binary, root, count, entries, budget, snapshot=False, election=False,
            previous=None, partial_vote=False):
    ports = reserve_ports(count * 3)
    nodes = [None] * count
    extra = () if budget is None else ("--raft-batch", str(budget))

    def start(i, old=False):
        peers = [ports[j*3+2] for j in range(count) if j != i]
        nodes[i] = NodeProc(previous if old else binary, os.path.join(root, f"data{i}"),
                            *ports[i*3:i*3+3], i+1, peers, extra=() if old else extra,
                            log_path=os.path.join(root, f"node{i}.log"))

    try:
        for i in range(count):
            start(i)
        leader, original = wait_leader(nodes)
        followers = [i for i in range(count) if nodes[i] is not leader]
        laggards = followers[-(count//2):]
        for i in laggards:
            nodes[i].kill()
        with connect(leader) as client:
            for index in range(entries):
                assert client.cmd("SET", f"entry{index}", f"value{index}") == "OK"
                if snapshot and index == entries//2:
                    assert client.cmd("SAVE") == "OK"
            before = client.info()
            check_info(before)
            assert before["published_lsn"] == entries, before
        if election:
            # The returning peer can vote for a candidate with a longer log.
            leader.kill()
            restarted = laggards.pop()
            start(restarted)
            leader, elected = wait_leader(nodes, timeout=12, exclude_id=leader.node_id)
            # At an exact batch boundary the returning voter's last data
            # frame can arrive one turn before the election barrier.
            # Require both replicas to publish the new term before SET.
            assert elected["term"] > original["term"]
            barrier = before["published_lsn"] + 1
            deadline = time.monotonic()+20
            for peer in (leader, nodes[restarted]):
                with connect(peer) as client:
                    while True:
                        status = client.info()
                        check_info(status)
                        if status["published_lsn"] >= barrier:
                            assert status["term"] == elected["term"], status
                            assert status["leader"] == leader.node_id, status
                            assert status["durable_lsn"] == status["published_lsn"], status
                            break
                        assert time.monotonic() < deadline, (barrier, status)
                        time.sleep(0.01)
            with connect(leader) as client:
                reply = client.cmd("SET", "newterm", "committed")
                assert reply == "OK", (reply, client.info())
                before = client.info()
            laggards.append(original["leader"]-1)
        if partial_vote:
            # The only follower that can acknowledge a new write must
            # first catch up on several batches of committed entries.
            nodes[followers[0]].kill()
        started = time.monotonic()
        for i in laggards:
            start(i, old=previous is not None)
        target = before["published_lsn"]
        if partial_vote:
            with connect(leader) as client:
                result = client.cmd("SET", "proposal", "visible")
                assert isinstance(result, tuple) and "no quorum" in result[1], result
                current = client.info()
                assert current["durable_lsn"] == target+1 and current["published_lsn"] == target
                assert current["raft_batch_yields"] > before["raft_batch_yields"]
                target += 1
                deadline = time.monotonic()+15
                while client.info()["published_lsn"] < target:
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
            start(followers[0])
        for replica in nodes:
            with connect(replica) as client:
                while True:
                    state = client.info()
                    check_info(state)
                    if state["published_lsn"] == target:
                        break
                    assert time.monotonic()-started < 25, (replica.node_id, state, target)
                    time.sleep(0.005)
                assert state["leader"] == leader.node_id, state
                if snapshot and replica.node_id-1 in laggards and not election:
                    assert state["base_lsn"] == before["base_lsn"] > 0
        elapsed = time.monotonic() - started
        for replica in nodes:
            with connect(replica) as client:
                for index in range(entries):
                    assert client.cmd("GET", f"entry{index}") == f"value{index}"
                if election:
                    assert client.cmd("GET", "newterm") == "committed"
                if partial_vote:
                    assert client.cmd("GET", "proposal") == "visible"
        with connect(leader) as client:
            after = client.info()
        if budget is not None:
            assert after["raft_batch_limit"] == budget
            assert 1 <= after["raft_batch_peak"] <= budget
            with contextlib.closing(PgClient(leader.pg_port)) as pg:
                metrics = dict(pg.query("SHOW deltadb.status")["rows"])
                assert int(metrics["raft_batch_peak"]) == after["raft_batch_peak"]
            if election:
                assert after["raft_backtracks"] > 0
            else:
                remaining = entries-before["base_lsn"]
                if previous:
                    assert after["raft_batch_peak"] == 1
                elif remaining >= budget:
                    assert after["raft_batch_peak"] == budget
                if snapshot:
                    assert after["raft_snapshot_acks"] >= len(laggards)
                if remaining > budget:
                    assert after["raft_batch_yields"] > before["raft_batch_yields"]
        print(f"nodes={count} entries={entries} budget={budget} snapshot={snapshot} "
              f"election={election} old={bool(previous)} partial={partial_vote} peak={after.get('raft_batch_peak')} catchup_ms={elapsed*1000:.2f}",
              flush=True)
    finally:
        for server in nodes:
            if server is not None:
                server.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--nodes", type=int, choices=(3, 5), default=3)
    parser.add_argument("--entries", type=int, default=128)
    parser.add_argument("--budget", type=int, default=16)
    parser.add_argument("--snapshot", action="store_true")
    scenarios = parser.add_mutually_exclusive_group()
    scenarios.add_argument("--baseline", action="store_true")
    scenarios.add_argument("--election", action="store_true")
    scenarios.add_argument("--previous", help="restart offline followers with the pre-batch binary")
    scenarios.add_argument("--partial-vote", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.budget <= 64 or not 2 <= args.entries <= 8190:
        parser.error("budget must be 1..64 and entries 2..8190")
    if args.partial_vote and (args.nodes != 3 or args.entries < args.budget*16 or args.snapshot):
        parser.error("partial-vote needs 3 nodes, at least 16 batches and no snapshot")
    os.environ.pop("DELTADB_PASSWORD", None)
    with tempfile.TemporaryDirectory(prefix="deltadb-catchup-") as root:
        catchup(os.path.abspath(args.binary), root, args.nodes, args.entries,
                None if args.baseline else args.budget, args.snapshot, args.election,
                args.previous, args.partial_vote)
