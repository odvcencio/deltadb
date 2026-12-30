#!/usr/bin/env python3
"""Reproducible throughput & scale benchmark harness for DeltaDB vs SQLite/PostgreSQL.

Uses only Python stdlib + tests/e2e_live_test.py helpers (zero pip dependencies).
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from e2e_live_test import NodeProc, PgClient, free_port


def percentile(samples, p):
    if not samples:
        return 0.0
    s = sorted(samples)
    idx = min(len(s) - 1, int(len(s) * p / 100.0))
    return s[idx]


def bench_result(ops, elapsed_s, latencies_ms, errors=0, extra=None):
    res = {
        "ops": ops,
        "elapsed_s": round(elapsed_s, 4),
        "ops_per_s": round(ops / elapsed_s, 1) if elapsed_s > 0 else 0.0,
        "p50_ms": round(percentile(latencies_ms, 50), 3),
        "p95_ms": round(percentile(latencies_ms, 95), 3),
        "p99_ms": round(percentile(latencies_ms, 99), 3),
        "errors": errors,
    }
    if extra:
        res.update(extra)
    return res


def pg_query_ok(pg, sql):
    r = pg.query(sql)
    if r["err"]:
        raise RuntimeError(f"SQL failed: {r['err']} | {sql[:120]}")
    return r


def run_deltadb_suite(binary, rows, batch_size, read_ops, write_ops, client_counts, vec_count, mixed_ops):
    results = {"engine": "deltadb", "binary": str(binary), "target_rows": rows}
    data_dir = tempfile.mkdtemp(prefix="ddb-bench-")
    pg_port = free_port()
    resp_port = free_port()
    while resp_port == pg_port:
        resp_port = free_port()

    node = NodeProc(str(binary), data_dir, pg_port, resp_port)
    try:
        pg = PgClient(pg_port, timeout=30.0)
        # 1. Bulk Load (accounts with 84B filler like pgbench)
        filler = "x" * 84
        pg_query_ok(pg, "CREATE TABLE accounts (aid INT PRIMARY KEY, bid INT NOT NULL, abalance INT NOT NULL, filler TEXT)")
        t0 = time.perf_counter()
        loaded = 0
        hit_full = None
        while loaded < rows:
            n = min(batch_size, rows - loaded)
            vals = ",".join(f"({loaded + i},{(loaded + i) % 100},{0},'{filler}')" for i in range(n))
            r = pg.query(f"INSERT INTO accounts (aid,bid,abalance,filler) VALUES {vals}")
            if r["err"]:
                hit_full = {"loaded_before_err": loaded, "err": r["err"]}
                break
            loaded += n
        load_s = time.perf_counter() - t0
        results["bulk_load_accounts"] = {
            "loaded_rows": loaded,
            "elapsed_s": round(load_s, 3),
            "rows_per_s": round(loaded / load_s, 1) if load_s > 0 else 0.0,
            "hit_capacity": hit_full,
        }
        print(f"  [bulk accounts] loaded={loaded}/{rows} in {load_s:.2f}s ({loaded/max(load_s,1e-6):.0f} rows/s)"
              + (f" HIT_CAP={hit_full}" if hit_full else ""))

        # Keep table name for reads even if capped
        active_rows = loaded

        # If accounts hit cap, also measure 2-col ledger? No, just benchmark over active_rows and report honestly.
        if active_rows >= 1000:
            # 2. Range & Top-K single-client latency (after warmup)
            for label, sql in [
                ("range_1k", f"SELECT COUNT(*) FROM accounts WHERE aid >= {active_rows // 2} AND aid < {active_rows // 2 + 1000}"),
                ("order_desc_limit10", "SELECT aid FROM accounts ORDER BY aid DESC LIMIT 10"),
                ("point_pk", f"SELECT abalance, filler FROM accounts WHERE aid = {active_rows // 2}"),
                ("count_star", "SELECT COUNT(*) FROM accounts"),
            ]:
                pg_query_ok(pg, sql)
                lats = []
                iters = 50 if label in ("range_1k", "order_desc_limit10") else 500
                t0 = time.perf_counter()
                for k in range(iters):
                    q = sql
                    if label == "point_pk":
                        aid = (k * 2654435761) % active_rows
                        q = f"SELECT abalance, filler FROM accounts WHERE aid = {aid}"
                    s = time.perf_counter()
                    pg_query_ok(pg, q)
                    lats.append((time.perf_counter() - s) * 1000.0)
                dt = time.perf_counter() - t0
                results[f"single_{label}"] = bench_result(iters, dt, lats)
                print(f"  [single {label}] {iters/dt:.1f} ops/s  p50={percentile(lats,50):.3f}ms  p99={percentile(lats,99):.3f}ms")

        # Release the setup connection so all server worker slots are free for concurrent runs.
        pg.close()

        # 3. Concurrent Read Scaling
        results["concurrent_reads"] = {}
        for nc in client_counts:
            per_client = max(10, read_ops // nc)
            barrier = threading.Barrier(nc)
            lock = threading.Lock()
            all_lats = []
            errs = [0]
            ok_ops = [0]

            def reader(cid):
                rng = random.Random(1000 + cid)
                lats = []
                local_ok = 0
                local_err = 0
                try:
                    c = PgClient(pg_port, timeout=30.0)
                except Exception:
                    with lock:
                        errs[0] += per_client
                    try:
                        barrier.wait(timeout=10.0)
                    except threading.BrokenBarrierError:
                        pass
                    return
                try:
                    barrier.wait(timeout=15.0)
                    for _ in range(per_client):
                        aid = rng.randrange(active_rows)
                        s = time.perf_counter()
                        r = c.query(f"SELECT abalance, filler FROM accounts WHERE aid = {aid}")
                        lats.append((time.perf_counter() - s) * 1000.0)
                        if r["err"]:
                            local_err += 1
                        else:
                            local_ok += 1
                except Exception:
                    local_err += per_client - local_ok - local_err
                finally:
                    c.close()
                with lock:
                    all_lats.extend(lats)
                    ok_ops[0] += local_ok
                    errs[0] += local_err

            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=nc) as ex:
                futs = [ex.submit(reader, cid) for cid in range(nc)]
                for f in futs:
                    f.result()
            dt = time.perf_counter() - t0
            r = bench_result(ok_ops[0], dt, all_lats, errs[0])
            results["concurrent_reads"][str(nc)] = r
            print(f"  [reads c={nc:3d}] {r['ops_per_s']:8.1f} ops/s  p50={r['p50_ms']:.3f}ms  p99={r['p99_ms']:.3f}ms  errs={errs[0]}")

        # 4. Concurrent Durable Write OLTP (UPDATE accounts SET abalance=...)
        results["concurrent_writes"] = {}
        for nc in client_counts:
            per_client = max(5, write_ops // nc)
            barrier = threading.Barrier(nc)
            lock = threading.Lock()
            all_lats = []
            errs = [0]
            ok_ops = [0]

            def writer(cid):
                rng = random.Random(2000 + cid)
                lats = []
                local_ok = 0
                local_err = 0
                try:
                    c = PgClient(pg_port, timeout=30.0)
                except Exception:
                    with lock:
                        errs[0] += per_client
                    try:
                        barrier.wait(timeout=10.0)
                    except threading.BrokenBarrierError:
                        pass
                    return
                try:
                    barrier.wait(timeout=15.0)
                    for step in range(per_client):
                        aid = rng.randrange(active_rows)
                        bal = (cid * 10000 + step) % 999999
                        s = time.perf_counter()
                        r = c.query(f"UPDATE accounts SET abalance = {bal} WHERE aid = {aid}")
                        lats.append((time.perf_counter() - s) * 1000.0)
                        if r["err"]:
                            local_err += 1
                        else:
                            local_ok += 1
                except Exception:
                    local_err += per_client - local_ok - local_err
                finally:
                    c.close()
                with lock:
                    all_lats.extend(lats)
                    ok_ops[0] += local_ok
                    errs[0] += local_err

            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=nc) as ex:
                futs = [ex.submit(writer, cid) for cid in range(nc)]
                for f in futs:
                    f.result()
            dt = time.perf_counter() - t0
            r = bench_result(ok_ops[0], dt, all_lats, errs[0])
            results["concurrent_writes"][str(nc)] = r
            print(f"  [writes c={nc:3d}] {r['ops_per_s']:8.1f} ops/s  p50={r['p50_ms']:.3f}ms  p99={r['p99_ms']:.3f}ms  errs={errs[0]}")

        # 5. Concurrent Mixed 80/20 OLTP (80% SELECT / 20% UPDATE)
        results["concurrent_mixed_80_20"] = {}
        for nc in client_counts:
            per_client = max(10, mixed_ops // nc)
            barrier = threading.Barrier(nc)
            lock = threading.Lock()
            all_lats = []
            errs = [0]
            ok_ops = [0]

            def mixer(cid):
                rng = random.Random(3000 + cid)
                lats = []
                local_ok = 0
                local_err = 0
                try:
                    c = PgClient(pg_port, timeout=30.0)
                except Exception:
                    with lock:
                        errs[0] += per_client
                    try:
                        barrier.wait(timeout=10.0)
                    except threading.BrokenBarrierError:
                        pass
                    return
                try:
                    barrier.wait(timeout=15.0)
                    for step in range(per_client):
                        aid = rng.randrange(active_rows)
                        if step % 5 == 0:
                            q = f"UPDATE accounts SET abalance = {step} WHERE aid = {aid}"
                        else:
                            q = f"SELECT abalance, filler FROM accounts WHERE aid = {aid}"
                        s = time.perf_counter()
                        r = c.query(q)
                        lats.append((time.perf_counter() - s) * 1000.0)
                        if r["err"]:
                            local_err += 1
                        else:
                            local_ok += 1
                except Exception:
                    local_err += per_client - local_ok - local_err
                finally:
                    c.close()
                with lock:
                    all_lats.extend(lats)
                    ok_ops[0] += local_ok
                    errs[0] += local_err

            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=nc) as ex:
                futs = [ex.submit(mixer, cid) for cid in range(nc)]
                for f in futs:
                    f.result()
            dt = time.perf_counter() - t0
            r = bench_result(ok_ops[0], dt, all_lats, errs[0])
            results["concurrent_mixed_80_20"][str(nc)] = r
            print(f"  [mixed80/20 c={nc:3d}] {r['ops_per_s']:8.1f} ops/s  p50={r['p50_ms']:.3f}ms  p99={r['p99_ms']:.3f}ms  errs={errs[0]}")

        # 6. Vector Upsert + Search benchmark
        pg = PgClient(pg_port, timeout=30.0)
        codes = "[" + ",".join(str((i * 3 + 1) % 16) for i in range(32)) + "]"
        v_loaded = 0
        v_err = None
        t0 = time.perf_counter()
        for vid in range(vec_count):
            r = pg.query(f"VEC_UPSERT({vid},1,3,{codes})")
            if r["err"]:
                v_err = {"at": vid, "err": r["err"]}
                break
            v_loaded += 1
        v_load_s = time.perf_counter() - t0
        v_lats = []
        v_iters = 50
        t0 = time.perf_counter()
        v_search_err = 0
        for _ in range(v_iters):
            s = time.perf_counter()
            r = pg.query(f"VEC_SEARCH(1,8,{codes})")
            v_lats.append((time.perf_counter() - s) * 1000.0)
            if r["err"]:
                v_search_err += 1
        v_dt = time.perf_counter() - t0
        results["vector"] = {
            "loaded": v_loaded,
            "load_s": round(v_load_s, 3),
            "load_err": v_err,
            "search": bench_result(v_iters, v_dt, v_lats, v_search_err),
        }
        print(f"  [vector] loaded={v_loaded}/{vec_count} ({v_load_s:.2f}s) search={v_iters/v_dt:.1f} qps p50={percentile(v_lats,50):.3f}ms"
              + (f" err={v_err}" if v_err else ""))

        pg.close()
    finally:
        node.kill()
        shutil.rmtree(data_dir, ignore_errors=True)
    return results


def run_sqlite_suite(rows, read_ops, write_ops):
    results = {"engine": "sqlite_wal_full", "target_rows": rows}
    tmp = tempfile.mkdtemp(prefix="ddb-sqlite-")
    db_path = os.path.join(tmp, "bench.db")
    try:
        conn = sqlite3.connect(db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("CREATE TABLE accounts (aid INTEGER PRIMARY KEY, bid INTEGER NOT NULL, abalance INTEGER NOT NULL, filler TEXT)")
        filler = "x" * 84
        t0 = time.perf_counter()
        conn.executemany(
            "INSERT INTO accounts VALUES (?,?,?,?)",
            [(i, i % 100, 0, filler) for i in range(rows)],
        )
        conn.commit()
        load_s = time.perf_counter() - t0
        results["bulk_load_accounts"] = {
            "loaded_rows": rows,
            "elapsed_s": round(load_s, 3),
            "rows_per_s": round(rows / load_s, 1),
        }
        print(f"  [sqlite bulk] {rows} rows in {load_s:.2f}s ({rows/load_s:.0f} rows/s)")

        for label, sql in [
            ("range_1k", f"SELECT COUNT(*) FROM accounts WHERE aid >= {rows // 2} AND aid < {rows // 2 + 1000}"),
            ("order_desc_limit10", "SELECT aid FROM accounts ORDER BY aid DESC LIMIT 10"),
            ("point_pk", f"SELECT abalance, filler FROM accounts WHERE aid = {rows // 2}"),
            ("count_star", "SELECT COUNT(*) FROM accounts"),
        ]:
            conn.execute(sql).fetchall()
            lats = []
            iters = 50 if label in ("range_1k", "order_desc_limit10") else 500
            t0 = time.perf_counter()
            for k in range(iters):
                s = time.perf_counter()
                if label == "point_pk":
                    aid = (k * 2654435761) % rows
                    conn.execute("SELECT abalance, filler FROM accounts WHERE aid = ?", (aid,)).fetchall()
                else:
                    conn.execute(sql).fetchall()
                lats.append((time.perf_counter() - s) * 1000.0)
            dt = time.perf_counter() - t0
            results[f"single_{label}"] = bench_result(iters, dt, lats)
            print(f"  [sqlite single {label}] {iters/dt:.1f} ops/s  p50={percentile(lats,50):.3f}ms  p99={percentile(lats,99):.3f}ms")

        # Single-writer durable UPDATE
        lats = []
        t0 = time.perf_counter()
        rng = random.Random(2000)
        n_w = min(200, write_ops)
        for step in range(n_w):
            aid = rng.randrange(rows)
            s = time.perf_counter()
            conn.execute("UPDATE accounts SET abalance = ? WHERE aid = ?", (step, aid))
            conn.commit()
            lats.append((time.perf_counter() - s) * 1000.0)
        dt = time.perf_counter() - t0
        results["durable_write_c1"] = bench_result(n_w, dt, lats)
        print(f"  [sqlite write c=1 WAL+FULL] {n_w/dt:.1f} ops/s  p50={percentile(lats,50):.3f}ms  p99={percentile(lats,99):.3f}ms")
        conn.close()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--out", default="")
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--batch-size", type=int, default=500)
    ap.add_argument("--read-ops", type=int, default=2000)
    ap.add_argument("--write-ops", type=int, default=400)
    ap.add_argument("--mixed-ops", type=int, default=1000)
    ap.add_argument("--clients", default="1,16,20,100")
    ap.add_argument("--vec-count", type=int, default=64)
    ap.add_argument("--with-sqlite", action="store_true")
    args = ap.parse_args()

    clients = [int(x) for x in args.clients.split(",") if x.strip()]
    print(f"=== Benchmarking DeltaDB ({args.binary}) rows={args.rows} clients={clients} ===")
    report = {
        "deltadb": run_deltadb_suite(
            args.binary, args.rows, args.batch_size, args.read_ops, args.write_ops, clients, args.vec_count, args.mixed_ops
        )
    }
    if args.with_sqlite:
        print(f"=== Benchmarking SQLite WAL+FULL rows={args.rows} ===")
        report["sqlite"] = run_sqlite_suite(args.rows, args.read_ops, args.write_ops)

    if args.out:
        Path(args.out).write_text(json.dumps(report, indent=2) + "\n")
        print(f"Saved report to {args.out}")


if __name__ == "__main__":
    main()
