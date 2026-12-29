"""Real-process progress regressions. Only the test relay can lose replies."""
import argparse
import contextlib
import socket
import tempfile
import threading
import time

from e2e_live_test import PgClient
from joint_consensus_test import Cluster, until


VOTERS = {1, 2, 3}


def stale_candidate(c):
    c.start(2)
    c.start(3)
    leader, _ = c.stable(VOTERS)
    with c.client(leader) as db:
        assert db.cmd("SET", "before", "durable") == "OK"
    _, state = c.stable(VOTERS, 1)
    c.stop({2, 3})
    # Node 1 campaigns more often than 2. Its higher term is real,
    # but its empty log can never win a vote from the fresh replica.
    c.start(1)
    until(lambda: c.states()[1]["term"] > state["term"])
    c.start(2)
    until(lambda: c.states()[2]["leader"] == 2, seconds=5)
    assert c.stable(VOTERS, 1)[0] == 2
    with c.client(2) as db:
        assert db.cmd("SET", "after", "elected") == "OK"
    c.stable(VOTERS, 2)
    with c.client(1) as db:
        assert db.cmd("MGET", "before", "after") == ["durable", "elected"]


def hidden_change(c):
    for i in sorted(VOTERS):
        c.start(i)
    first, _ = c.stable(VOTERS)
    with c.client(first) as db:
        assert db.cmd("SET", "before", "committed") == "OK"
    _, state = c.stable(VOTERS, 1)
    others = VOTERS-{first}
    c.stop(others)
    # Only the isolated leader knows about this proposed electorate.
    c.blocked(first, state, others)
    c.stop({first})
    for i in sorted(others):
        c.start(i)
    winner, elected = c.stable(VOTERS)
    assert winner in others and elected["term"] > state["term"]
    c.start(first)
    # No client writes can drive reconciliation. A heartbeat must never
    # trim the suffix, but a new leader's current-term entry replaces it.
    _, settled = c.stable(VOTERS, state["published_lsn"]+1)
    assert settled["raft_config_lsn"] == state["raft_config_lsn"]
    for i in VOTERS:
        with c.client(i) as db:
            assert db.cmd("GET", "before") == "committed"
            assert db.info()["durable_lsn"] == settled["published_lsn"]


def read_exact(sock, n):
    result = bytearray()
    while len(result) < n:
        part = sock.recv(n-len(result))
        if not part:
            raise EOFError()
        result.extend(part)
    return result


def relay(listener, target, c, stopped, dropped, redirected):
    # Forward the unmodified version 4 frame including its 32-byte tag.
    # Drop only the first successful batch reply, immediately after SAVE.
    while not stopped.is_set():
        try:
            client, _ = listener.accept()
            with client, socket.create_connection(("127.0.0.1", target), timeout=2) as server:
                client.settimeout(2)
                h = read_exact(client, 56)
                assert h[4] == 4
                size = int.from_bytes(h[8:12], "little")
                server.sendall(h + read_exact(client, size+32))
                ack = read_exact(server, 56+1+32)
                if not dropped.is_set() and h[5] == 5 and ack[56] == 1:
                    with c.client(2) as db:
                        assert db.cmd("SAVE") == "OK"
                    dropped.set()
                    continue
                if dropped.is_set() and ack[56] == 0 and ack[32:40] == (4).to_bytes(8, "little"):
                    redirected.set()
                client.sendall(ack)
        except (OSError, EOFError):
            # A peer is offline during the initial writes.
            continue


def compacted_retry(c):
    target = c.ports[5]
    stopped, dropped, redirected = threading.Event(), threading.Event(), threading.Event()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.settimeout(.1)
        listener.listen()
        worker = threading.Thread(target=relay, args=(listener, target, c, stopped, dropped, redirected))
        worker.start()
        try:
            c.ports[5] = listener.getsockname()[1]
            c.start(1)
            c.ports[5] = target
            c.start(3)
            assert c.stable(VOTERS)[0] == 1
            with c.client(1) as db:
                for i in range(12):
                    assert db.cmd("SET", f"k{i}", str(i)) == "OK"
            c.stable(VOTERS, 12)
            c.stop({3})
            c.start(2)
            assert dropped.wait(5) and redirected.wait(5)
            assert c.stable(VOTERS, 12)[0] == 1
            with c.client(1) as db:
                assert db.cmd("SET", "k12", "12") == "OK"
            c.stable(VOTERS, 13)
            with c.client(2) as db:
                assert db.cmd("MGET", *(f"k{i}" for i in range(13))) == [str(i) for i in range(13)]
        finally:
            stopped.set()
            worker.join()


def silent_peers(c):
    # Two TCP connections can succeed without either learner ever
    # reading or replying. One must not starve the other voter.
    with socket.socket() as first, socket.socket() as second:
        for s, port in ((first, c.ports[11]), (second, c.ports[14])):
            s.bind(("127.0.0.1", port))
            s.listen(64)
        c.start(1)
        c.start(2)
        leader, initial = c.stable(VOTERS)
        with contextlib.closing(PgClient(c.nodes[leader].pg_port, password=c.password)) as pg:
            for sql in ("CREATE TABLE probe (id INT PRIMARY KEY)", "INSERT INTO probe VALUES (7)"):
                result = pg.query(sql)
                assert result["err"] is None, (sql, result, initial)
        with c.client(leader) as db:
            reply = db.cmd("SET", "live", "yes")
            assert reply == "OK", (reply, initial)
        _, state = c.stable(VOTERS, 3)
        assert state["term"] == initial["term"]
        other = 3-leader
        with contextlib.closing(PgClient(c.nodes[other].pg_port, password=c.password)) as pg:
            assert pg.query("SELECT * FROM probe")["rows"] == [["7"]]
        with c.client(other) as db:
            assert db.cmd("GET", "live") == "yes"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    args = parser.parse_args()
    for test in (stale_candidate, hidden_change, compacted_retry, silent_peers):
        with tempfile.TemporaryDirectory() as root:
            cluster = Cluster(args.binary, root)
            try:
                test(cluster)
                print(test.__name__, "passed")
            finally:
                cluster.stop(cluster.nodes)
