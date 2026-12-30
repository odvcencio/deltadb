#!/usr/bin/env python3
"""Seeded live DeltaDB checks. Each suite owns a private loopback database."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
import os
from pathlib import Path
import random
import socket
import sqlite3
import statistics
import subprocess
import tempfile
import threading
import time

from e2e_live_test import NodeProc, PgClient, RespClient, free_port


@contextmanager
def server(binary, data, *extra):
    env = os.environ.copy()
    env.pop("DELTADB_PASSWORD", None)
    env.pop("DELTADB_RAFT_SECRET", None)
    pg, resp = free_port(), free_port()
    while pg == resp:
        resp = free_port()
    node = NodeProc(binary, data, pg, resp, extra=extra, env=env)
    try:
        yield node
    finally:
        node.kill()  # SIGKILL, including between rounds with uncheckpointed writes.


def query(pg, sql):
    result = pg.query(sql)
    assert not result["err"], (sql, result["err"])
    return result


def frame(*parts):
    out = [b"*%d\r\n" % len(parts)]
    for part in parts:
        out.append(b"$%d\r\n" % len(part) + part + b"\r\n")
    return b"".join(out)


def pipeline(args, data):
    with server(args.binary, data) as node, closing(RespClient(node.resp_port)) as r:
        payload = b"a\x00\r\nb"
        split = frame(b"PING", payload)
        for i in range(1, len(split)):
            # Wait for the preceding response before sending the rest.
            r.sock.sendall(b"PING\r\n" + split[:i])
            assert r._read_reply() == "PONG", i
            r.sock.sendall(split[i:])
            assert r._read_reply() == payload.decode(), i
        value = b"!" * (16384 - len(frame(b"PING", b"")) - 4)
        assert len(frame(b"PING", value)) == 16384
        assert r.cmd("PING", value) == value.decode()
        assert r.cmd("SET", "x", "x" * 256) == "OK"
        bulk = b"$256\r\n" + b"x" * 256 + b"\r\n"
        cases = [
            ("PING", frame(b"PING"), b"+PONG\r\n", 1024, 32),
            ("GET", b"GET x\r\n", bulk, 512, 32),
            ("MGET", b"MGET" + b" x" * 16 + b"\r\n", b"*16\r\n" + bulk * 16, 128, 8),
        ]
        for name, request, reply, width, batches in cases:
            request, reply = request * width, reply * width
            times = []
            for _ in range(5):
                start = time.perf_counter()
                for _ in range(batches):
                    r.sock.sendall(request)
                    assert r._readexact(len(reply)) == reply, name
                times.append(1000 * (time.perf_counter() - start))
            print(f"{name} commands={width*batches} median_ms={statistics.median(times):.3f}")
        # Cross both sides of a read batch boundary, then split an inline
        # command and interleave fully framed changes with the next reads.
        for width in (31, 32, 33, 65):
            r.sock.sendall(b"pInG\r\n" * width + b"sEt change old\r\ngEt chan")
            assert [r._read_reply() for _ in range(width)] == ["PONG"] * width
            assert r._read_reply() == "OK"
            r.sock.sendall(b"ge\r\n" + frame(b"SET", b"change", b"new") +
                           b"MGet change missing\r\nDEL change\r\nGET change\r\n")
            assert [r._read_reply() for _ in range(5)] == [
                "old", "OK", ["new", None], 1, None]
        # Adjacent values can have different header widths and arbitrary
        # bytes. Rewriting a slot must not leave the old frame visible.
        sizes = (0, 1, 9, 10, 99, 100, 255, 256)
        for lengths in (sizes, sizes[::-1]):
            values = [(b"\x00\r\nz" * 64)[:n] for n in lengths]
            keys = [str(i).encode() for i in range(len(values))]
            for k, v in zip(keys, values):
                assert r.cmd("SET", k, v) == "OK"
            assert r.cmd("MGET", *keys) == [v.decode() for v in values]
        for num in (-(2**63)-1, -(2**63), -1, 0, 2**63-2, 2**63-1, 2**63):
            assert r.cmd("SET", "n", str(num)) == "OK"
            result = r.cmd("INCR", "n")
            if -(2**63) <= num < 2**63-1:
                assert result == num+1, (num, result)
                num += 1
            else:
                assert result[0] == "ERR", (num, result)
            assert r.cmd("GET", "n") == str(num)
        r.sock.sendall(b"PING\r\nUNKNOWN\r\nQUIT\r\nSET late 1\r\n")
        assert r._read_reply() == "PONG" and r._read_reply()[0] == "ERR"
        assert r._read_reply() == "OK" and not r.buf and not r.sock.recv(1)
        for bad in (b"*0\r\n", b"*18\r\n", b"*1\r\n$16400\r\n", b"*1\r\n$4\r\nPING!\n",
                    b"*1\r\n+PING\r\n", b"*1\r\n$18446744073709551616\r\n", b"PING\r!"):
            with closing(RespClient(node.resp_port)) as c:
                c.sock.sendall(b"PING\r\n" + bad + b"SET late 1\r\n")
                assert c._read_reply() == "PONG", bad
                assert c._read_reply() == ("ERR", "ERR invalid frame"), bad
                assert not c.buf and not c.sock.recv(1), bad
        with closing(RespClient(node.resp_port)) as c:
            assert c.cmd("GET", "late") is None
    with server(args.binary, data, "--password", "sample") as node:
        with closing(RespClient(node.resp_port)) as r:
            r.sock.sendall(b"PING\r\nAUTH bad\r\nAUTH sample\r\nPING\r\nQUIT\r\n")
            assert r._read_reply()[1].startswith("NOAUTH")
            assert r._read_reply()[1].startswith("WRONGPASS")
            assert [r._read_reply() for _ in range(3)] == ["OK", "PONG", "OK"]


def native_pipeline(args, data):
    """All timed I/O and reply verification run inside a Kuda client."""
    with server(args.binary, data) as node:
        with closing(RespClient(node.resp_port)) as r:
            for i in range(16):
                assert r.cmd("SET", chr(97+i), chr(65+i)*256) == "OK"
        subprocess.run([args.pipeline_client.resolve(strict=True),
                        f"127.0.0.1:{node.resp_port}"], timeout=90,
                       env={"PATH": ""}, check=True)


def backpressure(args, data):
    """Keep all 16 RESP slots occupied while the writer and readers stall."""
    with server(args.binary, data) as node, ExitStack() as scope:
        def client():
            return scope.enter_context(closing(RespClient(node.resp_port, timeout=10)))

        active = client()
        assert active.cmd("SET", "x", "x" * 256) == "OK"
        slow = client()
        slow.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        blocked = [client() for _ in range(14)]
        for c in blocked:
            c.sock.sendall(b"PING\r\n*1\r\n$4\r\nPI")
            assert c._read_reply() == "PONG"
        request = b"MGET" + b" x" * 16 + b"\r\n"
        reply = b"*16\r\n" + (b"$256\r\n" + b"x" * 256 + b"\r\n") * 16
        # Queue over 8 MiB of responses. Wait for the writer to start,
        # then make other clients progress before consuming any bytes.
        slow.sock.sendall(request * 2048)
        assert slow.sock.recv(1, socket.MSG_PEEK) == b"*"
        with closing(PgClient(node.pg_port)) as pg:
            for i in range(1, 17):
                assert active.cmd("INCR", "counter") == i
                rows = query(pg, "SELECT v FROM kv WHERE k = 'counter'")["rows"]
                assert rows == [[str(i)]]
        for c in blocked:
            c.sock.sendall(b"NG\r\n")
            assert c._read_reply() == "PONG"
        for _ in range(2048):
            assert slow._readexact(len(reply)) == reply
        # Closing with unread replies tests connection-reset handling.
        slow.sock.sendall(request * 2048)
        assert slow.sock.recv(1, socket.MSG_PEEK) == b"*"
        slow.close()
        assert active.cmd("PING") == "PONG"
        with closing(RespClient(node.resp_port)) as replacement:
            assert replacement.cmd("GET", "counter") == "16"
        print(f"partial readers={len(blocked)} verified reply bytes={len(reply)*2048}")


def sql_model(args, data):
    rng = random.Random(args.seed)
    with closing(sqlite3.connect(":memory:", isolation_level=None)) as ref:
        for turn in range(args.rounds + 1):
            with server(args.binary, data) as node, closing(PgClient(node.pg_port)) as pg:
                def execute(sql):
                    actual = query(pg, sql)
                    expected = [[str(v) if v is not None else None for v in row]
                                for row in ref.execute(sql)]
                    assert actual["rows"] == expected, (turn, sql, actual["rows"][:5], expected[:5])

                if turn == 0:
                    execute("CREATE TABLE jobs (id INT PRIMARY KEY, score INT, label TEXT)")
                    execute("CREATE TABLE teams (gid INT PRIMARY KEY, name TEXT)")
                    for i in range(8):
                        execute(f"INSERT INTO teams VALUES (00{i}, 'g{i}')")
                    execute("INSERT INTO jobs VALUES (001, -0, '001')")
                    execute("SELECT * FROM jobs WHERE id = 1")
                    execute("SELECT * FROM jobs WHERE score = 0000")
                    execute("SELECT * FROM jobs WHERE label = '1'")
                    duplicate = pg.query("INSERT INTO jobs VALUES (1, 1, 'other')")
                    assert duplicate["err"]["C"] == "23505", duplicate
                    execute("CREATE INDEX by_score ON jobs (score)")
                    execute("CREATE INDEX by_gid ON teams (gid)")
                    execute("INSERT INTO jobs VALUES (-9223372036854775808, 1, 'min')")
                    execute("INSERT INTO jobs VALUES (9223372036854775807, 2, 'max')")
                execute("SELECT * FROM jobs ORDER BY id")
                if turn == args.rounds:
                    break
                for step in range(args.steps):
                    ident = rng.randrange(1, 129)
                    score = rng.randrange(-2, 10)
                    key, amount = f"{ident:04d}", f"{score:04d}"
                    if step % 8 == 0:
                        execute("BEGIN")
                    if not ref.execute("SELECT 1 FROM jobs WHERE id=?", (ident,)).fetchone():
                        execute(f"INSERT INTO jobs VALUES ({key}, {amount}, '{key}')")
                    elif rng.randrange(4):
                        execute(f"UPDATE jobs SET score = {amount} WHERE id = {key}")
                    else:
                        execute(f"DELETE FROM jobs WHERE id = {key}")
                    execute(f"SELECT * FROM jobs WHERE score = {amount} ORDER BY id")
                    if step % 8 == 7 or step + 1 == args.steps:
                        execute("ROLLBACK" if rng.randrange(4) == 0 else "COMMIT")
                        execute("SELECT * FROM jobs ORDER BY id")
                for direction in ("ASC", "DESC"):
                    for limit in (0, 1, 3, 8, 32, 256):
                        execute(f"SELECT * FROM jobs ORDER BY id {direction} LIMIT {limit}")
                        execute("SELECT * FROM jobs LEFT JOIN teams ON jobs.score = teams.gid "
                                f"ORDER BY jobs.id {direction} LIMIT {limit}")
                if turn % 2 == 0:
                    query(pg, "CHECKPOINT")
                execute(f"UPDATE jobs SET score = -0 WHERE id = {2**63-1}")


def mixed(args, data):
    # Force a stale SQL transaction, then check the sequence of RESP increments.
    expected = 0
    for turn in range(args.rounds + 1):
        with server(args.binary, data) as node, closing(PgClient(node.pg_port)) as pg:
            with closing(RespClient(node.resp_port)) as r:
                if turn == 0:
                    assert r.cmd("SET", "counter", "0") == "OK"
                assert r.cmd("GET", "counter") == str(expected)
                if turn == args.rounds:
                    break
                query(pg, "BEGIN")
                assert query(pg, "SELECT v FROM kv WHERE k = 'counter'")["rows"] == [[str(expected)]]
                query(pg, "SET counter = '-1'")
                start = threading.Barrier(args.clients, timeout=15)

                def writer(_):
                    with closing(RespClient(node.resp_port, timeout=90)) as c:
                        start.wait()
                        c.sock.sendall(frame(b"INCR", b"counter") * args.steps)
                        return [c._read_reply() for _ in range(args.steps)]

                with ThreadPoolExecutor(max_workers=args.clients) as pool:
                    results = [n for group in pool.map(writer, range(args.clients)) for n in group]
                end = expected + args.steps * args.clients
                assert sorted(results) == list(range(expected+1, end+1)), turn
                result = pg.query("COMMIT")
                assert result["err"] and result["err"]["C"] == "40001", result
                query(pg, "ROLLBACK")
                assert r.cmd("GET", "counter") == str(end)
                if turn % 2 == 0:
                    assert r.cmd("SAVE") == "OK"
                expected = end
    print(f"acknowledged increments={expected} serialization conflicts={args.rounds}")


def readers(args, data):
    """Concurrent MGET must observe one committed value even across a rewrite."""
    with server(args.binary, data) as node, closing(RespClient(node.resp_port, timeout=15)) as writer:
        assert writer.cmd("SET", "changing", "0") == "OK"
        start = threading.Barrier(args.clients+1, timeout=15)
        stop = threading.Event()

        def read_loop():
            previous = 0
            seen = 0
            with closing(RespClient(node.resp_port, timeout=15)) as client:
                start.wait()
                while not stop.is_set() or seen < 65:
                    client.sock.sendall((b"MGET" + b" changing"*16 + b"\r\n")*65)
                    for _ in range(65):
                        result = client._read_reply()
                        assert isinstance(result, list) and result == [result[0]]*16, result
                        value = int(result[0])
                        assert previous <= value <= args.steps, (previous, value)
                        previous = value
                        seen += 1
            return seen

        with ThreadPoolExecutor(max_workers=args.clients) as pool:
            work = [pool.submit(read_loop) for _ in range(args.clients)]
            try:
                start.wait()
                for i in range(args.steps):
                    assert writer.cmd("INCR", "changing") == i+1
            finally:
                stop.set()
            seen = sum(f.result() for f in work)
        assert writer.cmd("GET", "changing") == str(args.steps)
        print(f"consistent MGET replies={seen} concurrent increments={args.steps}")
    with server(args.binary, data) as node, closing(RespClient(node.resp_port)) as r:
        assert r.cmd("GET", "changing") == str(args.steps)


def capacity(args, data):
    limit = 1 << 20
    values = [(i, (i*3931 % 8192 - 4096)*99999999999991) for i in range(8192)]
    best = [[str(i), str(v)] for i, v in sorted(values, key=lambda pair: pair[1])[:8]]
    for turn in range(4):
        opened = time.perf_counter()
        with server(args.binary, data, "--page-budget-mb", "64") as node, closing(PgClient(node.pg_port, timeout=30)) as pg:
            ready = (time.perf_counter() - opened) * 1000
            if turn == 0:
                query(pg, "CREATE TABLE items (id INT PRIMARY KEY, v INT, pad TEXT, more TEXT)")
                query(pg, "CREATE INDEX ix ON items (v)")
                # Later keys have positive values, so the original eight minima stay valid.
                for start in range(0, limit, 1024):
                    batch = ",".join(f"({i},{values[i][1] if i < len(values) else i})"
                                     for i in range(start, start + 1024))
                    result = query(pg, "INSERT INTO items (id,v) VALUES " + batch)
                    assert result["tag"] == "INSERT 0 1024", result
                full = pg.query(f"INSERT INTO items (id,v) VALUES ({limit},0)")
                assert full["err"]["C"] == "53100", full
                # Every row now occupies a 64-byte slot. Growing one slot must fail.
                query(pg, "UPDATE items SET pad='abcdefghijklmnopqrstuvwxyz0'")
                growth = pg.query("UPDATE items SET more='abcdefghijklmnopqrstuvwxyz012345' WHERE id=0")
                assert growth["err"]["C"] == "53100", growth
                query(pg, "CHECKPOINT")
            assert query(pg, "SELECT COUNT(*) FROM items")["rows"] == [[str(limit)]]
            assert query(pg, "SELECT more FROM items WHERE id=0")["rows"] == [[None]]
            times = []
            for _ in range(10):
                start = time.perf_counter()
                rows = query(pg, "SELECT id,v FROM items ORDER BY v LIMIT 8")["rows"]
                times.append((time.perf_counter() - start) * 1000)
                assert rows == best, rows
            if turn:
                print(f"rows={limit} ready_ms={ready:.2f} limit8_median_ms={statistics.median(times):.3f}")


def wal(args, data):
    # Run each writer in an independent empty directory before the server
    # can change its output. This also tests creation of missing parents.
    expected = None
    for i, writer in enumerate(args.wal_example):
        root = Path(data, str(i), "db")
        subprocess.run([writer.resolve(strict=True), root], timeout=30, check=True)
        files = {p.name: p.read_bytes() for p in root.iterdir()}
        assert set(files) == {"state.snap", "checkpoint.ref", "active.wal"}, files.keys()
        assert len(files["active.wal"]) == 85
        if expected is None:
            expected = files
        else:
            for name in expected:
                assert files[name] == expected[name], (writer, name)
        with server(args.binary, str(root)) as node:
            with closing(RespClient(node.resp_port)) as r, closing(PgClient(node.pg_port)) as pg:
                assert r.cmd("MGET", "k", "v") == ["64", "new"]
                assert query(pg, "SELECT v FROM kv WHERE k = 'v'")["rows"] == [["new"]]
                assert r.cmd("INCR", "k") == 65
        with server(args.binary, str(root)) as node, closing(RespClient(node.resp_port)) as r:
            assert r.cmd("MGET", "k", "v") == ["65", "new"]
        print(f"recovered {writer.name} checkpoint and tail")


def main():
    if not __debug__:
        raise SystemExit("Run without -O so assertions are enabled")
    suites = {"pipeline": pipeline, "sql": sql_model, "mixed": mixed, "capacity": capacity,
              "backpressure": backpressure, "wal": wal, "native": native_pipeline, "readers": readers}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=31)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--steps", type=int, default=64)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--suite", choices=suites, action="append")
    parser.add_argument("--wal-example", type=Path, action="append",
                        help="compiled examples/wal program, repeat to compare backends")
    parser.add_argument("--pipeline-client", type=Path,
                        help="compiled tests/native_pipeline client")
    args = parser.parse_args()
    if bool(args.pipeline_client) != ("native" in (args.suite or ())):
        parser.error("use --suite native and --pipeline-client together")
    if bool(args.wal_example) != ("wal" in (args.suite or ())):
        parser.error("use --suite wal and --wal-example together")
    args.binary = str(args.binary.resolve(strict=True))
    if not 1 <= args.clients <= 15 or not 1 <= args.steps <= 512 or args.rounds < 1:
        parser.error("use 1..15 clients, 1..512 steps and at least one round")
    print(f"seed={args.seed} clients={args.clients} steps={args.steps} rounds={args.rounds}")
    for name in args.suite or ("pipeline", "sql", "mixed"):
        with tempfile.TemporaryDirectory(prefix="deltadb-") as data:
            suites[name](args, data)
        print(f"{name} passed")


if __name__ == "__main__":
    main()
