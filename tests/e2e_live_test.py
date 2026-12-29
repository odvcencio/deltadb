#!/usr/bin/env python3
"""Zero-Go live E2E, crash-recovery, 3-node Raft, and benchmark suite for DeltaDB."""

import argparse
import hmac
from pathlib import Path
import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port, timeout=5.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError as exc:
            last = exc
            time.sleep(0.02)
    raise RuntimeError(f"port {port} did not open within {timeout}s") from last


class RespClient:
    def __init__(self, port, timeout=5.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.buf = bytearray()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def _readline(self):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx >= 0:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("RESP EOF")
            self.buf.extend(chunk)

    def _readexact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("RESP EOF")
            self.buf.extend(chunk)
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def _read_reply(self):
        line = self._readline()
        tag, rest = line[:1], line[1:]
        if tag == b"+":
            return rest.decode("utf-8", "replace")
        if tag == b"-":
            return ("ERR", rest.decode("utf-8", "replace"))
        if tag == b":":
            return int(rest)
        if tag == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self._readexact(n)
            crlf = self._readexact(2)
            assert crlf == b"\r\n", f"bad bulk terminator: {crlf!r}"
            return data.decode("utf-8", "replace")
        if tag == b"*":
            n = int(rest)
            if n < 0:
                return None
            return [self._read_reply() for _ in range(n)]
        raise RuntimeError(f"unexpected RESP reply: {line!r}")

    def cmd(self, *parts):
        out = [f"*{len(parts)}\r\n".encode()]
        for p in parts:
            b = p.encode() if isinstance(p, str) else p
            out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        self.sock.sendall(b"".join(out))
        return self._read_reply()

    def info(self):
        raw = self.cmd("INFO")
        if isinstance(raw, tuple):
            raise RuntimeError(f"INFO failed: {raw}")
        res = {}
        for line in raw.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                res[k.strip()] = int(v.strip()) if v.strip().isdigit() else v.strip()
        return res


class PgClient:
    def __init__(self, port, timeout=5.0, password=None):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.sendall(struct.pack("!II", 8, 80877103))  # SSLRequest
        assert self.sock.recv(1) == b"N", "expected SSL deny 'N'"
        params = b"user\x00deltadb\x00database\x00deltadb\x00\x00"
        msg = struct.pack("!II", 8 + len(params), 196608) + params
        self.sock.sendall(msg)
        if password is not None:
            assert self._read_msg() == (b"R", struct.pack("!I", 3))
            value = password.encode() + b"\0"
            self.sock.sendall(b"p" + struct.pack("!I", 4 + len(value)) + value)
            kind, body = self._read_msg()
            if kind == b"E":
                self.sock.close()
                assert b"C28P01\0" in body, body
                raise PermissionError("28P01")
            assert (kind, body) == (b"R", bytes(4))
        while True:
            kind, _ = self._read_msg()
            if kind == b"Z":
                break

    def close(self):
        try:
            self.sock.sendall(b"X" + struct.pack("!I", 4))
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def _recv_exact(self, n):
        buf = bytearray()
        while len(buf) < n:
            c = self.sock.recv(n - len(buf))
            if not c:
                raise EOFError("PGWire EOF")
            buf.extend(c)
        return bytes(buf)

    def _read_msg(self):
        hdr = self._recv_exact(5)
        kind = hdr[:1]
        length = struct.unpack("!I", hdr[1:])[0]
        body = self._recv_exact(length - 4) if length > 4 else b""
        return kind, body

    def send_msg(self, kind, body=b""):
        self.sock.sendall(kind + struct.pack("!I", 4 + len(body)) + body)

    def send_parse(self, stmt, sql, param_oids=()):
        body = stmt.encode() + b"\x00" + sql.encode() + b"\x00" + struct.pack("!H", len(param_oids))
        for oid in param_oids:
            body += struct.pack("!I", oid)
        self.send_msg(b"P", body)

    def send_bind(self, portal, stmt, params=()):
        body = portal.encode() + b"\x00" + stmt.encode() + b"\x00" + struct.pack("!HH", 0, len(params))
        for val in params:
            raw = val.encode() if isinstance(val, str) else val
            body += struct.pack("!I", len(raw)) + raw
        body += struct.pack("!H", 0)
        self.send_msg(b"B", body)

    def send_describe(self, target_kind, name):
        self.send_msg(b"D", target_kind + name.encode() + b"\x00")

    def send_execute(self, portal, max_rows=0):
        self.send_msg(b"E", portal.encode() + b"\x00" + struct.pack("!I", max_rows))

    def send_close(self, target_kind, name):
        self.send_msg(b"C", target_kind + name.encode() + b"\x00")

    def sync(self):
        self.send_msg(b"S")
        msgs = []
        while True:
            kind, body = self._read_msg()
            msgs.append((kind, body))
            if kind == b"Z":
                return msgs

    def query(self, sql):
        payload = sql.encode() + b"\x00"
        self.sock.sendall(b"Q" + struct.pack("!I", 4 + len(payload)) + payload)
        rows = []
        cols = []
        tag = None
        err = None
        while True:
            kind, body = self._read_msg()
            if kind == b"T":
                ncols = struct.unpack("!H", body[:2])[0]
                p = 2
                cols = []
                for _ in range(ncols):
                    end = body.index(b"\x00", p)
                    cols.append(body[p:end].decode())
                    p = end + 1 + 18
            elif kind == b"D":
                ncols = struct.unpack("!H", body[:2])[0]
                p = 2
                row = []
                for _ in range(ncols):
                    clen = struct.unpack("!i", body[p : p + 4])[0]
                    p += 4
                    if clen < 0:
                        row.append(None)
                    else:
                        row.append(body[p : p + clen].decode())
                        p += clen
                rows.append(row)
            elif kind == b"C":
                tag = body[:-1].decode()
            elif kind == b"E":
                fields = {}
                p = 0
                while p < len(body) and body[p] != 0:
                    code = chr(body[p])
                    end = body.index(b"\x00", p + 1)
                    fields[code] = body[p + 1 : end].decode()
                    p = end + 1
                err = fields
            elif kind == b"Z":
                return {"cols": cols, "rows": rows, "tag": tag, "err": err}


class NodeProc:
    def __init__(self, binary, data_dir, pg_port, resp_port, raft_port=None, node_id=1, peers=None, log_path=None, extra=(), env=None):
        self.pg_port = pg_port
        self.resp_port = resp_port
        self.raft_port = raft_port
        self.node_id = node_id
        self.data_dir = data_dir
        args = [
            binary,
            "--pg", f"127.0.0.1:{pg_port}",
            "--resp", f"127.0.0.1:{resp_port}",
            "--data", data_dir,
            "--raft-id", str(node_id),
        ]
        if raft_port is not None:
            args += ["--raft", f"127.0.0.1:{raft_port}"]
        if peers:
            args += ["--peers", ",".join(f"127.0.0.1:{p}" for p in peers)]
        self.log_file = open(log_path, "w") if log_path else subprocess.DEVNULL
        self.proc = subprocess.Popen(args + list(extra), env=env, stdout=self.log_file, stderr=subprocess.STDOUT)
        try:
            wait_port(resp_port)
            wait_port(pg_port)
            if raft_port is not None:
                wait_port(raft_port)
        except BaseException:
            self.kill()
            raise

    def kill(self):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=5)
        if self.log_file not in (subprocess.DEVNULL, None):
            self.log_file.close()
            self.log_file = None


def measure_rss_kib(binary, work_dir):
    time_bin = shutil.which("time") or "/usr/bin/time"
    if not os.path.exists(time_bin):
        return None
    proc = subprocess.run(
        [time_bin, "-v", binary, "--self-check", "--data", os.path.join(work_dir, "rss_sc")],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "DELTADB_SELF_CHECK_OK" in proc.stdout
    m = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", proc.stderr)
    return int(m.group(1)) if m else None


def test_standalone_and_crash_recovery(binary, work_dir):
    data = os.path.join(work_dir, "solo")
    pg_p, resp_p = free_port(), free_port()
    srv = NodeProc(binary, data, pg_p, resp_p, log_path=os.path.join(work_dir, "solo.log"))
    try:
        rc = RespClient(resp_p)
        assert rc.cmd("PING") == "PONG"
        assert rc.cmd("PING", "hello") == "hello"
        assert rc.cmd("SET", "alpha", "one") == "OK"
        assert rc.cmd("GET", "alpha") == "one"
        assert rc.cmd("INCR", "hits") == 1
        assert rc.cmd("INCR", "hits") == 2
        assert rc.cmd("SET", "temp", "gone") == "OK"
        assert rc.cmd("DEL", "temp") == 1
        assert rc.cmd("GET", "temp") is None
        info = rc.info()
        assert info["durable_lsn"] >= 5 and info["wal_bytes"] > 0
        rc.close()

        pg = PgClient(pg_p)
        assert pg.query("SELECT version()")["rows"] == [["DeltaDB 0.4.0 (pure Kuda)"]]
        assert pg.query("SELECT v FROM kv WHERE k = 'alpha'")["rows"] == [["one"]]
        assert pg.query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")["tag"] == "CREATE TABLE"
        assert pg.query("CREATE INDEX idx_users_name ON users (name)")["tag"] == "CREATE INDEX"
        assert pg.query("CREATE TABLE orders (oid INT PRIMARY KEY, uid INT, item TEXT)")["tag"] == "CREATE TABLE"
        assert pg.query("INSERT INTO users VALUES (1, 'Ada')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO users VALUES (2, 'Linus')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO orders VALUES (10, 1, 'kernel')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO orders VALUES (11, 2, 'git')")["tag"] == "INSERT 0 1"
        assert pg.query("SELECT name FROM users WHERE name = 'Ada'")["rows"] == [["Ada"]]
        exp_idx = pg.query("EXPLAIN SELECT name FROM users WHERE name = 'Ada'")
        assert exp_idx["rows"] and "Index" in exp_idx["rows"][0][0], f"bad explain: {exp_idx}"
        joined = pg.query("SELECT * FROM users JOIN orders ON users.id = orders.uid")
        assert sorted(joined["rows"]) == [
            ["1", "Ada", "10", "1", "kernel"],
            ["2", "Linus", "11", "2", "git"],
        ], f"bad join: {joined}"
        exp_join = pg.query("EXPLAIN SELECT * FROM users JOIN orders ON users.id = orders.uid")
        assert exp_join["rows"] and ("Join" in exp_join["rows"][0][0] or "Nested Loop" in exp_join["rows"][0][0]), f"bad join explain: {exp_join}"

        # Vector upsert & search
        vec = "[" + ",".join(["10"] * 32) + "]"
        w = "[" + ",".join(["1"] * 32) + "]"
        assert pg.query(f"VEC_UPSERT(5, 1.0, 3, {vec})")["tag"] == "VEC_UPSERT"
        vres = pg.query(f"VEC_SEARCH(1, 5, {w})")
        assert vres["rows"] == [["5", "80.000000"]], f"bad vec: {vres}"

        # Concurrent 2-client ACID SSI 40001 write-skew check + ROLLBACK
        pg2 = PgClient(pg_p)
        assert pg.query("BEGIN")["tag"] == "BEGIN"
        assert pg2.query("BEGIN")["tag"] == "BEGIN"
        assert pg.query("SELECT v FROM kv WHERE k = 'alpha'")["rows"] == [["one"]]
        assert pg2.query("SELECT v FROM kv WHERE k = 'hits'")["rows"] == [["2"]]
        assert pg.query("SET hits = '10'")["tag"] == "SET"
        assert pg2.query("SET alpha = 'two'")["tag"] == "SET"
        c1 = pg.query("COMMIT")
        c2 = pg2.query("COMMIT")
        assert c1["tag"] == "COMMIT", f"tx1 failed: {c1}"
        assert c2["err"] and c2["err"].get("C") == "40001", f"expected 40001, got {c2}"
        assert pg2.query("ROLLBACK")["tag"] == "ROLLBACK"
        assert pg2.query("BEGIN")["tag"] == "BEGIN"
        assert pg2.query("SET ghost = 'no'")["tag"] == "SET"
        assert pg2.query("ROLLBACK")["tag"] == "ROLLBACK"
        assert pg2.query("SELECT v FROM kv WHERE k = 'ghost'")["rows"] == []
        pg2.close()

        # Validate without publishing partial DDL, duplicate rows or invalid types.
        last = dict(pg.query("SHOW deltadb.status")["rows"])["durable_lsn"]
        for bad in ("CREATE TABLE scratch (id INT, bad UNKNOWN)",
                    "INSERT INTO users VALUES (1, 'duplicate')",
                    "INSERT INTO orders VALUES (12, 'invalid', 'bad')"):
            assert pg.query(bad)["err"], bad
        assert pg.query("BEGIN")["tag"] == "BEGIN"
        for sql in ("CREATE TABLE scratch (id INT PRIMARY KEY)",
                    "CREATE INDEX scratch_idx ON scratch (id)",
                    "INSERT INTO scratch VALUES (42)", f"VEC_UPSERT(6, 1.0, 3, {vec})"):
            assert not pg.query(sql)["err"], sql
        assert pg.query("SELECT id FROM scratch WHERE id = '42'")["rows"] == [["42"]]
        assert len(pg.query(f"VEC_SEARCH(1, 5, {w})")["rows"]) == 2
        assert pg.query("ROLLBACK")["tag"] == "ROLLBACK"
        assert pg.query(f"VEC_SEARCH(1, 5, {w})")["rows"] == vres["rows"]
        assert dict(pg.query("SHOW deltadb.status")["rows"])["durable_lsn"] == last

        # Checkpoint compaction -> wal_bytes == 0
        before = {r[0]: int(r[1]) for r in pg.query("SHOW deltadb.status")["rows"]}
        assert before["wal_bytes"] > 0
        assert pg.query("CHECKPOINT")["tag"] == "CHECKPOINT"
        after = {r[0]: int(r[1]) for r in pg.query("SHOW deltadb.status")["rows"]}
        assert after["wal_bytes"] == 0, f"expected wal_bytes=0 after checkpoint: {after}"
        assert after["base_lsn"] == after["durable_lsn"]
        assert pg.query("SET post_ckpt = 'alive'")["tag"] == "SET"
        pg.close()

        # Concurrent multi-client RESP3 + durable SET throughput benchmark
        rc = RespClient(resp_p)
        n_get = 2000
        t0 = time.monotonic()
        for _ in range(n_get):
            assert rc.cmd("GET", "alpha") == "one"
        get_ops = n_get / (time.monotonic() - t0)

        n_set = 100
        t0 = time.monotonic()
        for i in range(n_set):
            assert rc.cmd("SET", f"b{i}", f"v{i}") == "OK"
        set_ops = n_set / (time.monotonic() - t0)

        # SAVE via RESP3 triggers atomic compaction
        assert rc.cmd("SAVE") == "OK"
        assert rc.info()["wal_bytes"] == 0
        assert rc.cmd("SET", "after_save", "durable") == "OK"
        rc.close()

        # Multi-client concurrent PGWire read throughput (2 workers)
        def pg_reader(iters, out_list, idx):
            c = PgClient(pg_p)
            for _ in range(iters):
                r = c.query("SELECT name FROM users WHERE name = 'Ada'")
                assert r["rows"] == [["Ada"]]
            c.close()
            out_list[idx] = iters

        counts = [0, 0]
        t0 = time.monotonic()
        th = [threading.Thread(target=pg_reader, args=(500, counts, i)) for i in range(2)]
        for t in th:
            t.start()
        for t in th:
            t.join()
        assert counts == [500, 500], counts
        pg_ops = sum(counts) / (time.monotonic() - t0)

        # Regression: oversized JOIN must return PGWire 53100 without crashing server
        pg = PgClient(pg_p)
        cols_a = ", ".join(["k INT"] + [f"c{i} TEXT" for i in range(7)])
        cols_b = ", ".join(["k INT"] + [f"d{i} TEXT" for i in range(7)])
        assert pg.query(f"CREATE TABLE ja ({cols_a})")["tag"] == "CREATE TABLE"
        assert pg.query(f"CREATE TABLE jb ({cols_b})")["tag"] == "CREATE TABLE"
        pad = "x" * 60
        vals = ", ".join(["1"] + [f"'{pad}'"] * 7)
        for _ in range(32):
            assert pg.query(f"INSERT INTO ja VALUES ({vals})")["tag"] == "INSERT 0 1"
            assert pg.query(f"INSERT INTO jb VALUES ({vals})")["tag"] == "INSERT 0 1"
        ovf = pg.query("SELECT * FROM ja JOIN jb ON ja.k = jb.k")
        assert ovf["err"] and ovf["err"].get("C") == "53100", f"expected 53100 on oversized JOIN, got {ovf}"
        assert pg.query("SELECT version()")["rows"] == [["DeltaDB 0.4.0 (pure Kuda)"]]
        pg.close()
    finally:
        srv.kill()

    # SIGKILL crash & restart recovery
    pg_p2, resp_p2 = free_port(), free_port()
    srv2 = NodeProc(binary, data, pg_p2, resp_p2, log_path=os.path.join(work_dir, "solo2.log"))
    try:
        rc = RespClient(resp_p2)
        assert rc.cmd("GET", "alpha") == "one"
        assert rc.cmd("GET", "hits") == "10"
        assert rc.cmd("GET", "post_ckpt") == "alive"
        assert rc.cmd("GET", "after_save") == "durable"
        assert rc.cmd("GET", "b99") == "v99"
        assert rc.cmd("GET", "ghost") is None
        info2 = rc.info()
        rc.close()
        pg = PgClient(pg_p2)
        assert pg.query("SELECT * FROM users JOIN orders ON users.id = orders.uid")["rows"] == [
            ["1", "Ada", "10", "1", "kernel"],
            ["2", "Linus", "11", "2", "git"],
        ]
        assert pg.query(f"VEC_SEARCH(1, 5, {w})")["rows"] == [["5", "80.000000"]]
        pg.close()
    finally:
        srv2.kill()

    return {
        "resp_get_ops": round(get_ops, 1),
        "resp_set_durable_ops": round(set_ops, 1),
        "pg_indexed_select_2c_ops": round(pg_ops, 1),
        "wal_before_ckpt": before["wal_bytes"],
        "wal_after_ckpt": after["wal_bytes"],
        "recovered_lsn": info2["durable_lsn"],
        "tables": info2["tables"],
        "vectors": info2["vectors"],
    }


def wait_leader(nodes, timeout=6.0, exclude_id=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = []
        for n in nodes:
            if n.proc.poll() is not None:
                continue
            try:
                rc = RespClient(n.resp_port, timeout=0.5)
                info = rc.info()
                rc.close()
                if info.get("leader") == n.node_id and (exclude_id is None or n.node_id != exclude_id):
                    leaders.append((n, info))
            except Exception:
                pass
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.05)
    raise RuntimeError("cluster did not elect a unique leader")


def wait_replica_kv(node, key, want, timeout=6.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            rc = RespClient(node.resp_port, timeout=0.5)
            got = rc.cmd("GET", key)
            info = rc.info()
            rc.close()
            if got == want:
                return info
        except Exception:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"node {node.node_id} did not replicate {key}={want!r}")


def test_raft_cluster(binary, work_dir):
    ports = []
    for _ in range(3):
        ports.append((free_port(), free_port(), free_port()))
    nodes = []
    try:
        for idx, (pg_p, resp_p, raft_p) in enumerate(ports):
            nid = idx + 1
            peers = [ports[j][2] for j in range(3) if j != idx]
            d = os.path.join(work_dir, f"raft_{nid}")
            nodes.append(NodeProc(binary, d, pg_p, resp_p, raft_p, nid, peers, os.path.join(work_dir, f"raft_{nid}.log")))

        leader, linfo = wait_leader(nodes)
        old_leader_id = leader.node_id
        initial_term = linfo["term"]
        followers = [n for n in nodes if n.node_id != old_leader_id]

        # Follower rejects writes cleanly
        frc = RespClient(followers[0].resp_port)
        fres = frc.cmd("SET", "nope", "1")
        assert isinstance(fres, tuple) and "READONLY" in fres[1], f"expected READONLY on follower, got {fres}"
        frc.close()

        # Write KV + SQL table + row + vector on leader and verify replication on BOTH followers
        lrc = RespClient(leader.resp_port)
        assert lrc.cmd("SET", "cluster_k1", "v1") == "OK"
        lrc.close()
        lpg = PgClient(leader.pg_port)
        assert lpg.query("CREATE TABLE items (id INT PRIMARY KEY, label TEXT)")["tag"] == "CREATE TABLE"
        assert lpg.query("INSERT INTO items VALUES (1, 'alpha')")["tag"] == "INSERT 0 1"
        vec = "[" + ",".join(["10"] * 32) + "]"
        w = "[" + ",".join(["1"] * 32) + "]"
        assert lpg.query(f"VEC_UPSERT(7, 1.0, 3, {vec})")["tag"] == "VEC_UPSERT"
        lpg.close()

        for f in followers:
            wait_replica_kv(f, "cluster_k1", "v1")
        fpg = PgClient(followers[0].pg_port)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            r = fpg.query("SELECT label FROM items WHERE id = '1'")
            if r["rows"] == [["alpha"]]:
                break
            time.sleep(0.05)
        assert fpg.query("SELECT label FROM items WHERE id = '1'")["rows"] == [["alpha"]]
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            vr = fpg.query(f"VEC_SEARCH(1, 5, {w})")
            if vr["rows"] == [["7", "80.000000"]]:
                break
            time.sleep(0.05)
        assert fpg.query(f"VEC_SEARCH(1, 5, {w})")["rows"] == [["7", "80.000000"]]
        fpg.close()

        # Phase 3B: replicate SQL UPDATE/DELETE, LEFT JOIN, ORDER BY/LIMIT, and Redis expiry
        lpg = PgClient(leader.pg_port)
        assert lpg.query("INSERT INTO items VALUES (2, 'beta')")["tag"] == "INSERT 0 1"
        assert lpg.query("INSERT INTO items VALUES (10, 'gamma')")["tag"] == "INSERT 0 1"
        assert lpg.query("UPDATE items SET label = 'beta2' WHERE id = 2")["tag"] == "UPDATE 1"
        assert lpg.query("DELETE FROM items WHERE id = 10")["tag"] == "DELETE 1"
        lpg.close()
        lrc = RespClient(leader.resp_port)
        assert lrc.cmd("SET", "ttl_repl", "alive", "EX", "120") == "OK"
        assert lrc.cmd("PEXPIRE", "ttl_repl", "180000") == 1
        lrc.close()
        for f in followers:
            wait_replica_kv(f, "ttl_repl", "alive")
            frc = RespClient(f.resp_port)
            assert frc.cmd("PTTL", "ttl_repl") > 60000
            frc.close()
            fpg = PgClient(f.pg_port)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                r = fpg.query("SELECT id, label FROM items ORDER BY id DESC LIMIT 2")
                if r["rows"] == [["2", "beta2"], ["1", "alpha"]]:
                    break
                time.sleep(0.05)
            assert fpg.query("SELECT id, label FROM items ORDER BY id DESC LIMIT 2")["rows"] == [
                ["2", "beta2"],
                ["1", "alpha"],
            ]
            fpg.close()

        # Kill follower #2, write offline entries, CHECKPOINT on leader, write 1 more entry
        victim = followers[1]
        v_idx = nodes.index(victim)
        v_ports = ports[v_idx]
        v_dir = victim.data_dir
        victim.kill()

        lrc = RespClient(leader.resp_port)
        for i in range(5):
            assert lrc.cmd("SET", f"offline_{i}", f"val_{i}") == "OK"
        ckpt_before = lrc.info()
        assert ckpt_before["wal_bytes"] > 0
        assert lrc.cmd("SAVE") == "OK"
        ckpt_after = lrc.info()
        assert ckpt_after["wal_bytes"] == 0 and ckpt_after["base_lsn"] == ckpt_after["durable_lsn"]
        assert lrc.cmd("SET", "post_snap", "converged") == "OK"
        lrc.close()

        # Restart killed follower -> must catch up via InstallSnapshot + AppendWalEntry!
        v_peers = [ports[j][2] for j in range(3) if j != v_idx]
        victim = NodeProc(binary, v_dir, v_ports[0], v_ports[1], v_ports[2], v_idx + 1, v_peers, os.path.join(work_dir, f"raft_{v_idx+1}_r.log"))
        nodes[v_idx] = victim

        vinfo = wait_replica_kv(victim, "post_snap", "converged", timeout=8.0)
        assert vinfo["base_lsn"] >= ckpt_after["base_lsn"], f"expected InstallSnapshot base_lsn>={ckpt_after['base_lsn']}, got {vinfo}"
        vrc = RespClient(victim.resp_port)
        assert vrc.cmd("GET", "cluster_k1") == "v1"
        for i in range(5):
            assert vrc.cmd("GET", f"offline_{i}") == f"val_{i}"
        vrc.close()
        vpg = PgClient(victim.pg_port)
        assert vpg.query("SELECT label FROM items WHERE id = '1'")["rows"] == [["alpha"]]
        assert vpg.query(f"VEC_SEARCH(1, 5, {w})")["rows"] == [["7", "80.000000"]]
        vpg.close()

        def restart(old):
            i = old.node_id - 1
            peer_ports = [ports[j][2] for j in range(3) if j != i]
            nodes[i] = NodeProc(binary, old.data_dir, *ports[i], old.node_id, peer_ports)
            return nodes[i]

        # Keep both followers running through the first election.
        leader.kill()
        new_leader, nl_info = wait_leader(nodes, timeout=8.0, exclude_id=old_leader_id)
        assert nl_info["term"] > initial_term, f"expected term > {initial_term}, got {nl_info}"
        nlrc = RespClient(new_leader.resp_port)
        assert nlrc.cmd("SET", "after_failover", "ok") == "OK"
        nlrc.close()
        survivor = [n for n in nodes if n.proc.poll() is None and n.node_id != new_leader.node_id][0]
        wait_replica_kv(survivor, "after_failover", "ok", timeout=6.0)

        rejoined = restart(leader)
        recovered = wait_replica_kv(rejoined, "after_failover", "ok", timeout=8.0)
        assert recovered["leader"] == new_leader.node_id

        # Isolate the new leader, then replace its uncommitted suffix.
        others = [n for n in nodes if n != new_leader]
        for n in others:
            wait_replica_kv(n, "after_failover", "ok")
            n.kill()
        isolated = RespClient(new_leader.resp_port)
        published = isolated.info()["published_lsn"]
        failed = isolated.cmd("SET", "discard_me", "uncommitted")
        assert isinstance(failed, tuple) and "no quorum" in failed[1], failed
        state = isolated.info()
        assert state["durable_lsn"] == published + 1 and state["published_lsn"] == published
        assert isolated.cmd("GET", "discard_me") is None
        isolated.close()
        new_leader.kill()
        for n in others:
            restart(n)
        replacement, _ = wait_leader(nodes, timeout=8.0)
        rc = RespClient(replacement.resp_port)
        assert rc.cmd("SET", "replacement", "committed") == "OK"
        rc.close()
        restart(new_leader)
        for n in nodes:
            info = wait_replica_kv(n, "replacement", "committed", timeout=8.0)
            assert info["leader"] == replacement.node_id and info["published_lsn"] > published
            rc = RespClient(n.resp_port)
            assert rc.cmd("GET", "discard_me") is None
            rc.close()

        return {
            "initial_leader": old_leader_id,
            "initial_term": initial_term,
            "snapshot_base_lsn": ckpt_after["base_lsn"],
            "victim_recovered_base_lsn": vinfo["base_lsn"],
            "new_leader": new_leader.node_id,
            "new_term": nl_info["term"],
        }
    finally:
        for n in nodes:
            n.kill()


def crc32c(data):
    c = 0xFFFFFFFF
    for b in data:
        c ^= b
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if (c & 1) else (c >> 1)
    return c ^ 0xFFFFFFFF


def raft_frame(kind, term, sender, index, log_term, commit, payload, version=1):
    hdr = bytearray(56)
    hdr[0:4] = b"RAFT"
    hdr[4] = version
    hdr[5] = kind
    struct.pack_into("<H", hdr, 6, 24)
    struct.pack_into("<I", hdr, 8, len(payload))
    struct.pack_into("<I", hdr, 12, 0)
    struct.pack_into("<QQQQQ", hdr, 16, term, sender, index, log_term, commit)
    struct.pack_into("<I", hdr, 12, crc32c(bytes(hdr) + payload))
    return bytes(hdr) + payload


def send_raft_frame(port, kind, term, sender, index, log_term, commit, payload):
    with socket.create_connection(("127.0.0.1", port), timeout=3.0) as s:
        s.sendall(raft_frame(kind, term, sender, index, log_term, commit, payload))
        buf = bytearray()
        while len(buf) < 57:
            chunk = s.recv(4096)
            if not chunk:
                raise EOFError("Raft reply EOF")
            buf.extend(chunk)
        return buf[56]


def test_phase3b_features(binary, work_dir):
    data = os.path.join(work_dir, "phase3b")
    pg_p, resp_p = free_port(), free_port()
    srv = NodeProc(binary, data, pg_p, resp_p, log_path=os.path.join(work_dir, "phase3b.log"))
    try:
        # 1. SQL UPDATE, DELETE, LEFT JOIN, ORDER BY (INT & TEXT), LIMIT, undo
        pg = PgClient(pg_p)
        assert pg.query("CREATE TABLE items3b (id INT PRIMARY KEY, grp INT, name TEXT)")["tag"] == "CREATE TABLE"
        assert pg.query("CREATE INDEX idx_items3b_name ON items3b (name)")["tag"] == "CREATE INDEX"
        assert pg.query("CREATE TABLE notes3b (nid INT PRIMARY KEY, iid INT, body TEXT)")["tag"] == "CREATE TABLE"
        assert pg.query("INSERT INTO items3b VALUES (1, 1, 'charlie')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO items3b VALUES (2, 2, 'alpha')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO items3b VALUES (10, 1, 'bravo')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO notes3b VALUES (100, 1, 'first')")["tag"] == "INSERT 0 1"
        assert pg.query("INSERT INTO notes3b VALUES (101, 10, 'tenth')")["tag"] == "INSERT 0 1"

        assert pg.query("UPDATE items3b SET name = 'O''Brien' WHERE id = 2")["tag"] == "UPDATE 1"
        assert pg.query("SELECT name FROM items3b WHERE name = 'alpha'")["rows"] == []
        assert pg.query("SELECT id FROM items3b WHERE name = 'O''Brien'")["rows"] == [["2"]]
        assert pg.query("UPDATE items3b SET name = 'noop' WHERE id = 999")["tag"] == "UPDATE 0"

        # Duplicate PK rejected cleanly; valid PK rekey updates lookup
        dup = pg.query("UPDATE items3b SET id = 1 WHERE id = 2")
        assert dup["err"] and dup["err"].get("C") == "23505", dup
        assert pg.query("UPDATE items3b SET id = 20 WHERE id = 2")["tag"] == "UPDATE 1"

        # LEFT JOIN keeps unmatched rows with SQL NULL (None) and sorts numerically
        lj = pg.query("SELECT * FROM items3b LEFT JOIN notes3b ON items3b.id = notes3b.iid ORDER BY items3b.id ASC")
        assert lj["rows"] == [
            ["1", "1", "charlie", "100", "1", "first"],
            ["10", "1", "bravo", "101", "10", "tenth"],
            ["20", "2", "O'Brien", None, None, None],
        ], f"bad left join: {lj}"
        assert pg.query("SELECT id, name FROM items3b ORDER BY id DESC LIMIT 2")["rows"] == [
            ["20", "O'Brien"],
            ["10", "bravo"],
        ]
        assert pg.query("SELECT name FROM items3b ORDER BY name ASC LIMIT 2")["rows"] == [
            ["O'Brien"],
            ["bravo"],
        ]

        # Transactional ROLLBACK restores UPDATE + DELETE + indexes
        assert pg.query("BEGIN")["tag"] == "BEGIN"
        assert pg.query("UPDATE items3b SET grp = 9 WHERE grp = 1")["tag"] == "UPDATE 2"
        assert pg.query("DELETE FROM items3b WHERE id = 20")["tag"] == "DELETE 1"
        assert pg.query("SELECT id FROM items3b WHERE id = 20")["rows"] == []
        assert pg.query("ROLLBACK")["tag"] == "ROLLBACK"
        assert pg.query("SELECT id, grp, name FROM items3b ORDER BY id ASC")["rows"] == [
            ["1", "1", "charlie"],
            ["10", "1", "bravo"],
            ["20", "2", "O'Brien"],
        ]
        assert pg.query("DELETE FROM items3b WHERE id = 999")["tag"] == "DELETE 0"
        assert pg.query("DELETE FROM items3b WHERE id = 20")["tag"] == "DELETE 1"
        assert pg.query("SELECT id FROM items3b WHERE name = 'O''Brien'")["rows"] == []

        # 2. PGWire v3 extended query (Parse, Bind, Describe, Execute, Close, Sync)
        pg.send_parse("u1", "UPDATE items3b SET name = $1 WHERE id = $2", (25, 23))
        pg.send_describe(b"S", "u1")
        pg.send_bind("p1", "u1", ("x'y; DROP TABLE items3b; --", "1"))
        pg.send_execute("p1", 0)
        msgs = pg.sync()
        kinds = [k for k, _ in msgs]
        assert kinds == [b"1", b"t", b"n", b"2", b"C", b"Z"], msgs
        assert msgs[1][1][:2] == struct.pack("!H", 2)
        assert msgs[4][1] == b"UPDATE 1\x00"
        assert msgs[5][1] == b"I"
        assert pg.query("SELECT name FROM items3b WHERE id = 1")["rows"] == [["x'y; DROP TABLE items3b; --"]]

        # Invalid INT4 parameter returns 22P02 and skips following msgs until Sync
        pg.send_bind("pbad", "u1", ("safe", "notanint"))
        pg.send_execute("pbad", 0)
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"E", b"Z"] and b"C22P02\x00" in msgs[0][1], msgs

        # Error inside BEGIN yields ReadyForQuery 'E', cleared by ROLLBACK
        assert pg.query("BEGIN")["tag"] == "BEGIN"
        pg.send_bind("pbad2", "u1", ("safe", "notanint"))
        pg.send_execute("pbad2", 0)
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"E", b"Z"] and msgs[-1][1] == b"E", msgs
        assert pg.query("ROLLBACK")["tag"] == "ROLLBACK"

        # Suspended portal pagination (max_rows=1 -> 's', resume -> remaining + 'C')
        pg.send_parse("", "SELECT id, name FROM items3b ORDER BY id ASC")
        pg.send_bind("", "")
        pg.send_describe(b"P", "")
        pg.send_execute("", 1)
        msgs1 = pg.sync()
        assert [k for k, _ in msgs1] == [b"1", b"2", b"T", b"D", b"s", b"Z"], msgs1
        pg.send_execute("", 0)
        msgs2 = pg.sync()
        assert [k for k, _ in msgs2] == [b"D", b"C", b"Z"], msgs2
        assert msgs2[1][1] == b"SELECT 2\x00"

        # Close + closed stmt rejected + bounded 4-slot named statement limit
        pg.send_close(b"P", "p1")
        pg.send_close(b"S", "u1")
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"3", b"3", b"Z"], msgs
        pg.send_bind("p1", "u1", ("z", "1"))
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"E", b"Z"], msgs
        pg.send_close(b"S", "")
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"3", b"Z"], msgs
        for i in range(4):
            pg.send_parse(f"n{i}", "SELECT id FROM items3b WHERE id = $1")
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"1", b"1", b"1", b"1", b"Z"], msgs
        pg.send_parse("n4", "SELECT id FROM items3b WHERE id = $1")
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"E", b"Z"] and b"C53100\x00" in msgs[0][1], msgs
        pg.send_close(b"S", "n0")
        pg.send_parse("n4", "SELECT id FROM items3b WHERE id = $1")
        msgs = pg.sync()
        assert [k for k, _ in msgs] == [b"3", b"1", b"Z"], msgs
        pg.close()

        # 3. Redis expiry (EX/PX, EXPIRE/PEXPIRE, TTL/PTTL, live expiration, INCR, MGET)
        rc = RespClient(resp_p)
        assert rc.cmd("SET", "persist_k", "keep") == "OK"
        assert rc.cmd("TTL", "persist_k") == -1 and rc.cmd("PTTL", "persist_k") == -1
        assert rc.cmd("SET", "ttl_k", "timed", "EX", "60") == "OK"
        assert 1 <= rc.cmd("TTL", "ttl_k") <= 60
        assert rc.cmd("EXPIRE", "ttl_k", "120") == 1
        assert 61 <= rc.cmd("TTL", "ttl_k") <= 120
        assert rc.cmd("EXPIRE", "missing_k", "10") == 0
        assert rc.cmd("PEXPIRE", "missing_k", "100") == 0
        assert isinstance(rc.cmd("SET", "bad", "v", "EX", "0"), tuple)
        assert rc.cmd("SET", "exp_px", "10", "px", "250") == "OK"
        assert rc.cmd("INCR", "exp_px") == 11
        assert 0 < rc.cmd("PTTL", "exp_px") <= 250
        assert rc.cmd("SET", "clr_k", "v1", "EX", "60") == "OK"
        assert rc.cmd("SET", "clr_k", "v2") == "OK"
        assert rc.cmd("TTL", "clr_k") == -1
        # Max 16-key MGET (17 RESP args total)
        args16 = [f"mk{i}" for i in range(16)]
        assert rc.cmd("SET", "mk0", "a") == "OK"
        assert rc.cmd("SET", "mk15", "z") == "OK"
        got16 = rc.cmd("MGET", *args16)
        assert got16 == ["a"] + [None] * 14 + ["z"], got16
        time.sleep(0.40)
        assert rc.cmd("GET", "exp_px") is None
        assert rc.cmd("TTL", "exp_px") == -2 and rc.cmd("PTTL", "exp_px") == -2
        assert rc.cmd("DEL", "exp_px") == 0
        assert rc.cmd("MGET", "persist_k", "ttl_k", "missing_k", "exp_px") == ["keep", "timed", None, None]
        pg = PgClient(pg_p)
        assert pg.query("SELECT v FROM kv WHERE k = 'exp_px'")["rows"] == []
        pg.close()
        assert rc.cmd("SAVE") == "OK"
        rc.close()

        # 4. 36 simultaneous live clients (16 RESP3 + 20 PGWire; >= 32 hammering R/W)
        barrier = threading.Barrier(36)
        errors = []
        err_lock = threading.Lock()

        def record_err(tag, exc):
            with err_lock:
                errors.append((tag, repr(exc)))

        def resp_hammer(idx):
            c = None
            try:
                c = RespClient(resp_p, timeout=15.0)
                barrier.wait(timeout=10.0)
                for j in range(10):
                    assert c.cmd("SET", f"c_r_{idx}", f"v_{j}") == "OK"
                    assert c.cmd("GET", f"c_r_{idx}") == f"v_{j}"
                    assert c.cmd("INCR", "conc_counter") >= 1
                assert c.cmd("MGET", f"c_r_{idx}", "persist_k") == [f"v_9", "keep"]
            except Exception as exc:
                record_err(f"resp-{idx}", exc)
            finally:
                if c:
                    c.close()

        def pg_hammer(idx):
            c = None
            try:
                c = PgClient(pg_p, timeout=15.0)
                barrier.wait(timeout=10.0)
                row_id = 100 + idx
                assert c.query(f"INSERT INTO items3b VALUES ({row_id}, 5, 'p{idx}')")["tag"] == "INSERT 0 1"
                assert c.query(f"UPDATE items3b SET name = 'u{idx}' WHERE id = {row_id}")["tag"] == "UPDATE 1"
                assert c.query(f"SELECT name FROM items3b WHERE id = {row_id}")["rows"] == [[f"u{idx}"]]
                assert c.query(f"SELECT id FROM items3b WHERE id = {row_id} ORDER BY id ASC LIMIT 1")["rows"] == [[str(row_id)]]
            except Exception as exc:
                record_err(f"pg-{idx}", exc)
            finally:
                if c:
                    c.close()

        threads = [threading.Thread(target=resp_hammer, args=(i,)) for i in range(16)]
        threads += [threading.Thread(target=pg_hammer, args=(i,)) for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60.0)
        assert not errors, f"concurrent client failures: {errors}"
    finally:
        srv.kill()

    # Verify persistence across SIGKILL restart
    pg_p2, resp_p2 = free_port(), free_port()
    srv2 = NodeProc(binary, data, pg_p2, resp_p2, log_path=os.path.join(work_dir, "phase3b_r.log"))
    try:
        rc = RespClient(resp_p2)
        assert rc.cmd("GET", "persist_k") == "keep" and rc.cmd("TTL", "persist_k") == -1
        assert rc.cmd("GET", "ttl_k") == "timed" and rc.cmd("PTTL", "ttl_k") > 1000
        assert rc.cmd("GET", "exp_px") is None
        assert rc.cmd("GET", "conc_counter") == "160"
        for i in range(16):
            assert rc.cmd("GET", f"c_r_{i}") == "v_9"
        rc.close()
        pg = PgClient(pg_p2)
        assert pg.query("SELECT id, name FROM items3b WHERE id = 1")["rows"] == [["1", "x'y; DROP TABLE items3b; --"]]
        assert len(pg.query("SELECT id FROM items3b ORDER BY id ASC")["rows"]) == 22
        pg.close()
    finally:
        srv2.kill()
    return {"simultaneous_clients": 36, "resp_clients": 16, "pg_clients": 20, "conc_counter": 160}


def test_restart_double_vote_prevention(binary, work_dir):
    data = os.path.join(work_dir, "double_vote")
    pg_p, resp_p, raft_p = free_port(), free_port(), free_port()
    srv = NodeProc(binary, data, pg_p, resp_p, raft_p, 1, [], os.path.join(work_dir, "dv1.log"))
    try:
        rc = RespClient(resp_p)
        target_term = rc.info()["term"] + 5
        rc.close()
        assert send_raft_frame(raft_p, 1, target_term, 2, 0, 0, 0, b"") == 1
        assert send_raft_frame(raft_p, 1, target_term, 3, 0, 0, 0, b"") == 0
    finally:
        srv.kill()

    pg_p2, resp_p2, raft_p2 = free_port(), free_port(), free_port()
    srv2 = NodeProc(binary, data, pg_p2, resp_p2, raft_p2, 1, [], os.path.join(work_dir, "dv2.log"))
    try:
        rc = RespClient(resp_p2)
        assert rc.info()["term"] == target_term
        rc.close()
        # Same term, different candidate MUST be denied after SIGKILL restart
        assert send_raft_frame(raft_p2, 1, target_term, 3, 0, 0, 0, b"") == 0
        # Same term, same candidate remains granted
        assert send_raft_frame(raft_p2, 1, target_term, 2, 0, 0, 0, b"") == 1
    finally:
        srv2.kill()


def test_corrupt_snapshot_preserves_state(binary, work_dir):
    data = os.path.join(work_dir, "snap_guard")
    pg_p, resp_p, raft_p = free_port(), free_port(), free_port()
    srv = NodeProc(binary, data, pg_p, resp_p, raft_p, 1, [], os.path.join(work_dir, "snap_guard.log"))
    try:
        rc = RespClient(resp_p)
        assert rc.cmd("SET", "keep_me", "intact") == "OK"
        before = rc.info()
        # Craft a snapshot with valid KV header length but corrupt trailing TBS1 image.
        kv = b"\x04evil\x03bad"
        bad_snap = struct.pack("<IH", 6 + len(kv), len(kv)) + kv + (b"\x00\x00" * 64) + b"TBS1BAD!"
        ack = send_raft_frame(raft_p, 3, before["term"] + 1, 2, before["durable_lsn"] + 5, before["term"] + 1, before["durable_lsn"] + 5, bad_snap)
        assert ack == 0, f"expected corrupt InstallSnapshot rejected (0), got {ack}"
        assert rc.cmd("GET", "keep_me") == "intact"
        assert rc.cmd("GET", "evil") is None
        after = rc.info()
        assert after["durable_lsn"] == before["durable_lsn"], f"LSN mutated on corrupt snapshot: {before} -> {after}"
        rc.close()
    finally:
        srv.kill()


def wal_set(seq, payload):
    header = bytearray(80)
    struct.pack_into("<HBBHHIIQQQ", header, 0, 0x4357, 1, 5, 0, 80,
                     80 + len(payload), len(payload), seq, seq - 1, 1)
    struct.pack_into("<I", header, 72, crc32c(payload))
    struct.pack_into("<I", header, 76, crc32c(header[:76]))
    return bytes(header) + payload


def test_startup_refusals(binary, work_dir):
    def refuse(data, message, *options):
        proc = subprocess.run([binary, "--data", str(data), *options],
                              capture_output=True, text=True, timeout=5)
        assert proc.returncode == 1 and message in proc.stderr, proc

    legacy = Path(work_dir, "legacy")
    legacy.mkdir()
    (legacy / "checkpoint.snap").write_bytes(b"DDS1")
    refuse(legacy, "incompatible v0.1.0 data directory (checkpoint.snap detected)")
    assert not (legacy / "active.wal").exists()
    old = Path(work_dir, "legacy_wal")
    old.mkdir()
    payload = struct.pack("<II", 65, 1) + b"k" * 65 + b"v"
    (old / "active.wal").write_bytes(wal_set(1, payload))
    refuse(old, "incompatible v0.1.0 WAL record format")

    damaged = Path(work_dir, "damaged")
    damaged.mkdir()
    wal = damaged / "active.wal"
    bad = wal_set(1, b"\x01av")[:-1] + b"x"
    for records in (bad, bad + wal_set(2, b"\x01bw")):
        wal.write_bytes(records)
        refuse(damaged, "refusing to start cluster node with damaged WAL",
               "--raft", "127.0.0.1:31001", "--peers", "127.0.0.1:31002")
        assert wal.read_bytes() == records
    return damaged


def test_damaged_standalone(binary, work_dir, damaged):
    # Also accept a valid one-byte NUL key whose payload fits both formats.
    ambiguous = struct.pack("<II", 1, 1) + b"kv"
    (damaged / "active.wal").write_bytes(wal_set(1, ambiguous) + b"corrupt" + wal_set(3, b"\x01bw"))
    log = Path(work_dir, "damaged.log")
    srv = NodeProc(binary, str(damaged), free_port(), free_port(), log_path=log)
    try:
        rc = RespClient(srv.resp_port)
        assert rc.cmd("GET", b"\0").encode() == ambiguous[2:]
        assert rc.cmd("GET", "b") == "w"
        assert rc.info()["wal_corrupt_skipped"] == 1
        rc.close()
        pg = PgClient(srv.pg_port)
        assert dict(pg.query("SHOW deltadb.status")["rows"])["wal_corrupt_skipped"] == "1"
        pg.close()
        assert "WARNING skipped damaged WAL" in log.read_text()
    finally:
        srv.kill()


def test_wal_scan_boundaries(binary, work_dir):
    data = Path(work_dir, "scan")
    data.mkdir()
    log = data / "active.wal"
    # The scanner can start a header at 4,017 positions in each 4 KiB read.
    # Include the last such position, the next one, and both ends of the
    # overlap. No candidate may cause the scanner to skip its stated length.
    records = wal_set(1, b"\x01av")
    gaps = [4017, 4018, 4095, 4096, 4097, 2 * 4017 + 1, 65537]
    for i, gap in enumerate(gaps):
        bad = bytearray(wal_set(2 + i, b"\x01zbad"))
        bad[-1] ^= 1
        stale = wal_set(1, b"\x01astale")
        # Header has a valid checksum and an impossible advertised size.
        oversized = bytearray(bad[:80])
        struct.pack_into("<II", oversized, 8, 65537, 65537 - 80)
        struct.pack_into("<I", oversized, 76, crc32c(oversized[:76]))
        junk = bad + stale + oversized
        records += junk + b"\x57" * (gap - len(junk))
        records += wal_set(2 + i, bytes([1, 98 + i, 65 + i]))
    log.write_bytes(records + b"\x57\x43\x01" * 1400)
    srv = NodeProc(binary, str(data), free_port(), free_port())
    try:
        client = RespClient(srv.resp_port)
        assert client.cmd("GET", "a") == "v"
        assert client.cmd("GET", "z") is None
        for i in range(len(gaps)):
            assert client.cmd("GET", chr(98 + i)) == chr(65 + i)
        info = client.info()
        assert info["wal_corrupt_skipped"] == len(gaps) + 1, info
        assert info["durable_lsn"] == len(gaps) + 1, info
        assert log.read_bytes() == records
        client.close()
    finally:
        srv.kill()


def test_wal_checkpoint_window(binary, work_dir):
    data = Path(work_dir, "checkpoint-window")
    data.mkdir()
    log = data / "active.wal"
    srv = NodeProc(binary, str(data), free_port(), free_port())
    try:
        client = RespClient(srv.resp_port)
        assert client.cmd("SET", "n", "1") == "OK"
        assert client.cmd("INCR", "n") == 2
        before = log.read_bytes()
        assert client.cmd("SAVE") == "OK"
        assert log.stat().st_size == 0
        client.close()
    finally:
        srv.kill()

    # A crash between publishing the checked snapshot and truncating the WAL
    # can leave the previous complete prefix. Reopen twice to check that the
    # first new append is replayable and the old INCR never runs again.
    log.write_bytes(before)
    for value in (2, 3):
        srv = NodeProc(binary, str(data), free_port(), free_port())
        try:
            client = RespClient(srv.resp_port)
            info = client.info()
            assert info["wal_corrupt_skipped"] == 0, info
            assert info["base_lsn"] == 2 and info["durable_lsn"] == value, info
            assert client.cmd("GET", "n") == str(value)
            assert client.cmd("INCR", "n") == value + 1
            client.close()
        finally:
            srv.kill()

    # Even a checksum-valid frame at the checkpoint index must match its term.
    wrong = bytearray(before)
    start = struct.unpack_from("<I", wrong, 8)[0]
    wrong[start + 32] ^= 1
    struct.pack_into("<I", wrong, start + 76, crc32c(wrong[start:start + 76]))
    log.write_bytes(wrong)
    proc = subprocess.run([binary, "--data", str(data), "--raft", "127.0.0.1:31001",
                           "--peers", "127.0.0.1:31002"], capture_output=True,
                          text=True, timeout=5)
    assert proc.returncode == 1 and "damaged WAL" in proc.stderr, proc
    assert log.read_bytes() == wrong


def test_auth(binary, work_dir):
    password = "client-password"
    for mode in ("password", "override", "environment", "raft_only"):
        data = Path(work_dir, mode)
        env = dict(os.environ)
        extra = ["--password", password]
        secret = password.encode()
        if mode == "override":
            secret = b"r" * 80
            extra += ["--raft-secret", secret.decode()]
        if mode == "raft_only":
            extra = ["--raft-secret", "peer-secret"]
            secret = b"peer-secret"
        if mode == "environment":
            env["DELTADB_PASSWORD"] = password
            extra = []
        srv = NodeProc(binary, str(data), free_port(), free_port(), free_port(),
                       extra=extra, env=env)
        try:
            rc = RespClient(srv.resp_port)
            if mode != "raft_only":
                assert rc.cmd("GET", "private")[1].startswith("NOAUTH")
                assert rc.cmd("AUTH", "incorrect")[1].startswith("WRONGPASS")
                assert rc.cmd("AUTH", password) == "OK"
                try:
                    PgClient(srv.pg_port, password="incorrect")
                except PermissionError as exc:
                    assert str(exc) == "28P01"
                else:
                    raise AssertionError("invalid password accepted")
                pg = PgClient(srv.pg_port, password=password)
                assert pg.query("SELECT version()")["rows"] == [["DeltaDB 0.4.0 (pure Kuda)"]]
                pg.close()
            before = rc.info()
            meta = data / "raft_meta.dat"
            # A fresh node creates its vote file on the first durable
            # term change. Invalid input must not even create the file.
            def metadata():
                return meta.read_bytes() if meta.exists() else None

            original = metadata()
            args = (1, before["term"] + 10, 2, 0, 0, 0, b"")
            frame = raft_frame(*args, version=2)
            tag = hmac.digest(secret, frame, "sha256")
            wrong = password.encode() if mode == "override" else b"wrong"
            forged = frame + hmac.digest(wrong, frame, "sha256")
            original_frame = raft_frame(*args[:-1], b"abc", version=2)
            changed = raft_frame(*args[:-1], b"abd", version=2)
            tampered = changed + hmac.digest(secret, original_frame, "sha256")
            for invalid in (raft_frame(*args), frame, frame + tag[:-1], forged, tampered):
                with socket.create_connection(("127.0.0.1", srv.raft_port), timeout=3) as sock:
                    sock.sendall(invalid)
                    sock.shutdown(socket.SHUT_WR)
                    try:
                        assert sock.recv(1) == b""
                    except ConnectionResetError:
                        pass
                assert rc.info() == before and metadata() == original
            with socket.create_connection(("127.0.0.1", srv.raft_port), timeout=3) as sock:
                sock.sendall(frame + tag)
                reply = bytearray()
                while len(reply) < 89:
                    chunk = sock.recv(89 - len(reply))
                    if not chunk:
                        break
                    reply.extend(chunk)
                reply = bytes(reply)
                assert len(reply) == 89 and reply[4:6] == b"\x02\x04" and reply[56] == 1
                assert hmac.compare_digest(reply[57:], hmac.digest(secret, reply[:57], "sha256"))
            assert rc.info()["term"] == args[1]
            persisted = meta.read_bytes()
            assert len(persisted) == 32 and struct.unpack_from("<QQ", persisted, 8) == args[1:3]
            assert struct.unpack_from("<I", persisted, 28)[0] == crc32c(persisted[:28])
            rc.close()
        finally:
            srv.kill()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--label", default="deltadbd")
    args = ap.parse_args()

    os.environ.pop("DELTADB_PASSWORD", None)
    binary = os.path.abspath(args.binary)
    elf_bytes = os.path.getsize(binary)
    work_dir = tempfile.mkdtemp(prefix="deltadb-e2e-")
    try:
        damaged = test_startup_refusals(binary, work_dir)
        test_damaged_standalone(binary, work_dir, damaged)
        test_wal_scan_boundaries(binary, work_dir)
        test_wal_checkpoint_window(binary, work_dir)
        test_auth(binary, work_dir)
        rss_kib = measure_rss_kib(binary, work_dir)
        solo = test_standalone_and_crash_recovery(binary, work_dir)
        p3b = test_phase3b_features(binary, work_dir)
        test_restart_double_vote_prevention(binary, work_dir)
        test_corrupt_snapshot_preserves_state(binary, work_dir)
        raft = test_raft_cluster(binary, work_dir)
        print(f"E2E_LIVE_OK label={args.label} elf_bytes={elf_bytes} peak_rss_kib={rss_kib}")
        print(f"STANDALONE {solo}")
        print(f"PHASE3B {p3b}")
        print(f"RAFT_CLUSTER {raft}")
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
