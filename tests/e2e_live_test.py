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
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError(f"port {port} did not open within {timeout}s")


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
        wait_port(resp_port)
        wait_port(pg_port)
        if raft_port is not None:
            wait_port(raft_port)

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
        assert pg.query("SELECT version()")["rows"] == [["DeltaDB 0.3.0 (pure Kuda)"]]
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
        assert pg.query("SELECT version()")["rows"] == [["DeltaDB 0.3.0 (pure Kuda)"]]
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
        assert fpg.query(f"VEC_SEARCH(1, 5, {w})")["rows"] == [["7", "80.000000"]]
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
                assert pg.query("SELECT version()")["rows"] == [["DeltaDB 0.3.0 (pure Kuda)"]]
                pg.close()
            before = rc.info()
            meta = data / "raft_meta.dat"
            original = meta.read_bytes()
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
                assert rc.info() == before and meta.read_bytes() == original
            with socket.create_connection(("127.0.0.1", srv.raft_port), timeout=3) as sock:
                sock.sendall(frame + tag)
                reply = sock.recv(89, socket.MSG_WAITALL)
                assert len(reply) == 89 and reply[4:6] == b"\x02\x04" and reply[56] == 1
                assert hmac.compare_digest(reply[57:], hmac.digest(secret, reply[:57], "sha256"))
            assert rc.info()["term"] == args[1]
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
        test_auth(binary, work_dir)
        rss_kib = measure_rss_kib(binary, work_dir)
        solo = test_standalone_and_crash_recovery(binary, work_dir)
        test_corrupt_snapshot_preserves_state(binary, work_dir)
        raft = test_raft_cluster(binary, work_dir)
        print(f"E2E_LIVE_OK label={args.label} elf_bytes={elf_bytes} peak_rss_kib={rss_kib}")
        print(f"STANDALONE {solo}")
        print(f"RAFT_CLUSTER {raft}")
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
