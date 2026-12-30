#!/usr/bin/env python3
"""Wave 2 differential (vs SQLite3) and multimodel feature test suite for DeltaDB."""

import argparse
import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from e2e_live_test import NodeProc, PgClient, free_port


def norm_val(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return f"{float(v):.4f}" if isinstance(v, float) else str(v)
    s = str(v)
    try:
        if "." in s:
            f = float(s)
            if f.is_integer():
                return str(int(f))
            return f"{f:.4f}"
    except ValueError:
        pass
    return s


def norm_rows(rows):
    out = []
    for r in rows:
        nr = []
        for c in r:
            if isinstance(c, float) and c.is_integer():
                nr.append(str(int(c)))
            else:
                nr.append(norm_val(c))
        out.append(nr)
    return out


def ok(pg, sql):
    res = pg.query(sql)
    assert res["err"] is None, f"DeltaDB error for {sql!r}: {res['err']}"
    return res


def assert_diff(label, pg, con, sql, sort_rows=False):
    pg_res = ok(pg, sql)
    sq_rows = [list(r) for r in con.execute(sql).fetchall()]
    got = norm_rows(pg_res["rows"])
    exp = norm_rows(sq_rows)
    if sort_rows:
        got = sorted(got, key=lambda r: tuple("" if x is None else str(x) for x in r))
        exp = sorted(exp, key=lambda r: tuple("" if x is None else str(x) for x in r))
    assert got == exp, f"[{label}] MISMATCH for {sql!r}\n  DeltaDB: {got}\n  SQLite : {exp}"
    print(f"  OK {label} ({len(got)} rows)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    args = ap.parse_args()

    tmp = tempfile.mkdtemp(prefix="ddb-w2diff-")
    node = None
    try:
        pg_port = free_port()
        resp_port = free_port()
        data_dir = os.path.join(tmp, "data")
        log_path = os.path.join(tmp, "server.log")
        node = NodeProc(args.binary, data_dir, pg_port, resp_port, log_path=log_path)
        pg = PgClient(pg_port)
        con = sqlite3.connect(":memory:")

        # --- 1. GROUP BY / HAVING / Aggregates / ANALYZE ---
        print("[1/8] GROUP BY, HAVING, Aggregates & ANALYZE")
        ddl_sales = "CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, cat TEXT NOT NULL, amount INT, price FLOAT)"
        ok(pg, ddl_sales)
        con.execute(ddl_sales)
        rows = [
            (1, "east", "a", 10, 1.5),
            (2, "east", "a", 20, 2.5),
            (3, "east", "b", 5, 3.0),
            (4, "west", "a", 40, 4.0),
            (5, "west", "b", None, 5.0),
            (6, "west", "b", 15, 2.0),
            (7, "north", "a", 30, 1.0),
            (8, "north", "a", 30, 1.0),
        ]
        for r in rows:
            vals = ", ".join("NULL" if x is None else (f"'{x}'" if isinstance(x, str) else str(x)) for x in r)
            sql = f"INSERT INTO sales (id, region, cat, amount, price) VALUES ({vals})"
            ok(pg, sql)
            con.execute(sql)
        ok(pg, "ANALYZE sales")
        assert_diff("group_1col_aggs", pg, con,
                    "SELECT region, COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount) FROM sales GROUP BY region ORDER BY region")
        assert_diff("group_2col", pg, con,
                    "SELECT region, cat, COUNT(*), SUM(amount) FROM sales GROUP BY region, cat ORDER BY region, cat", sort_rows=True)
        assert_diff("group_having", pg, con,
                    "SELECT region, SUM(amount) AS total FROM sales GROUP BY region HAVING SUM(amount) > 30 ORDER BY total DESC")
        assert_diff("count_distinct", pg, con,
                    "SELECT region, COUNT(DISTINCT amount) FROM sales GROUP BY region ORDER BY region")
        assert_diff("group_avg_limit_offset", pg, con,
                    "SELECT region, AVG(amount) AS a FROM sales GROUP BY region ORDER BY a DESC LIMIT 2 OFFSET 0")

        # --- 2. Vectorized Hash Join (INNER & LEFT on unindexed cols) ---
        print("[2/8] Vectorized Hash Join (INNER & LEFT)")
        ddl_d = "CREATE TABLE depts (did INT PRIMARY KEY, dname TEXT NOT NULL, code TEXT NOT NULL)"
        ddl_e = "CREATE TABLE emps (eid INT PRIMARY KEY, name TEXT NOT NULL, dcode TEXT NOT NULL, sal INT NOT NULL)"
        for q in (ddl_d, ddl_e):
            ok(pg, q)
            con.execute(q)
        for q in [
            "INSERT INTO depts (did, dname, code) VALUES (1, 'eng', 'E'), (2, 'sales', 'S'), (3, 'ops', 'O')",
            "INSERT INTO emps (eid, name, dcode, sal) VALUES (1, 'ada', 'E', 100), (2, 'bob', 'E', 120), (3, 'cy', 'S', 90), (4, 'dan', 'X', 80)",
        ]:
            ok(pg, q)
            con.execute(q)
        assert_diff("hash_inner_join_text", pg, con,
                    "SELECT emps.name, depts.dname FROM emps INNER JOIN depts ON emps.dcode = depts.code ORDER BY emps.name")
        assert_diff("hash_left_join_text", pg, con,
                    "SELECT emps.name, depts.dname FROM emps LEFT JOIN depts ON emps.dcode = depts.code ORDER BY emps.name")

        # --- 3. Composite PK, UNIQUE, FK, CHECK, DEFAULT, SERIAL, ARITH, ALTER, ON CONFLICT, RETURNING, DROP/TRUNCATE ---
        print("[3/8] Constraints, DDL & DML")
        ok(pg, "CREATE TABLE cpk (a INT, b INT, v TEXT, PRIMARY KEY (a, b))")
        ok(pg, "INSERT INTO cpk (a, b, v) VALUES (1, 1, 'x')")
        ok(pg, "INSERT INTO cpk (a, b, v) VALUES (1, 2, 'y')")
        dup = pg.query("INSERT INTO cpk (a, b, v) VALUES (1, 1, 'z')")
        assert dup["err"] and dup["err"].get("C") == "23505", f"expected 23505 for composite PK dup, got {dup}"
        print("  OK composite_pk_allow_partial_reject_dup")

        ok(pg, "CREATE TABLE parents (pid INT PRIMARY KEY, pname TEXT UNIQUE, age INT CHECK (age >= 0))")
        ok(pg, "CREATE TABLE children (cid SERIAL PRIMARY KEY, pid INT REFERENCES parents(pid), tag TEXT DEFAULT 'none')")
        ok(pg, "INSERT INTO parents (pid, pname, age) VALUES (1, 'p1', 30)")
        bad_chk = pg.query("INSERT INTO parents (pid, pname, age) VALUES (2, 'p2', -5)")
        assert bad_chk["err"] and bad_chk["err"].get("C") == "23514", f"expected 23514 for CHECK violation, got {bad_chk}"
        bad_uniq = pg.query("INSERT INTO parents (pid, pname, age) VALUES (2, 'p1', 10)")
        assert bad_uniq["err"] and bad_uniq["err"].get("C") == "23505", f"expected 23505 for UNIQUE violation, got {bad_uniq}"
        bad_fk = pg.query("INSERT INTO children (pid) VALUES (999)")
        assert bad_fk["err"] and bad_fk["err"].get("C") == "23503", f"expected 23503 for FK violation, got {bad_fk}"
        ret_ins = ok(pg, "INSERT INTO children (pid) VALUES (1) RETURNING cid, pid, tag")
        assert ret_ins["rows"] == [["1", "1", "none"]], f"unexpected RETURNING insert: {ret_ins}"
        bad_del = pg.query("DELETE FROM parents WHERE pid = 1")
        assert bad_del["err"] and bad_del["err"].get("C") == "23503", f"expected 23503 on parent delete, got {bad_del}"
        print("  OK unique_check_fk_serial_default_returning")

        ok(pg, "ALTER TABLE parents ADD COLUMN score INT DEFAULT 10")
        assert ok(pg, "SELECT pid, score FROM parents WHERE pid = 1")["rows"] == [["1", "10"]]
        ok(pg, "UPDATE parents SET score = score + 5 WHERE pid = 1")
        ret_upd = ok(pg, "UPDATE parents SET score = score - 3 WHERE pid = 1 RETURNING pid, score")
        assert ret_upd["rows"] == [["1", "12"]], f"unexpected RETURNING update: {ret_upd}"
        ok(pg, "INSERT INTO parents (pid, pname, age, score) VALUES (1, 'dup', 1, 1) ON CONFLICT (pid) DO NOTHING")
        ok(pg, "INSERT INTO parents (pid, pname, age, score) VALUES (1, 'dup', 1, 1) ON CONFLICT (pid) DO UPDATE SET score = score + 8")
        assert ok(pg, "SELECT score FROM parents WHERE pid = 1")["rows"] == [["20"]]
        ret_del = ok(pg, "DELETE FROM children WHERE cid = 1 RETURNING cid, tag")
        assert ret_del["rows"] == [["1", "none"]], f"unexpected RETURNING delete: {ret_del}"
        ok(pg, "TRUNCATE TABLE children")
        assert ok(pg, "SELECT COUNT(*) FROM children")["rows"] == [["0"]]
        ok(pg, "DROP TABLE children")
        dropped = pg.query("SELECT * FROM children")
        assert dropped["err"] is not None, f"dropped table should not be selectable: {dropped}"
        print("  OK alter_arith_on_conflict_truncate_drop")

        # --- 4. Window Functions (incl. multi-window query) ---
        print("[4/8] Window Functions")
        assert_diff("window_row_number", pg, con,
                    "SELECT id, region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY id) AS rn FROM sales ORDER BY id")
        assert_diff("window_rank_dense", pg, con,
                    "SELECT id, region, RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS rk, DENSE_RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS drk FROM sales WHERE amount IS NOT NULL ORDER BY id")
        assert_diff("window_sum_count", pg, con,
                    "SELECT id, region, SUM(amount) OVER (PARTITION BY region) AS s, COUNT(*) OVER (PARTITION BY region) AS c FROM sales ORDER BY id")

        # --- 5. CTEs & Subqueries ---
        print("[5/8] CTEs & Subqueries")
        assert_diff("cte_basic", pg, con,
                    "WITH big AS (SELECT id, region, amount FROM sales WHERE amount >= 20) SELECT id, region, amount FROM big WHERE region = 'west' ORDER BY id")
        assert_diff("subq_in", pg, con,
                    "SELECT id, region FROM sales WHERE region IN (SELECT region FROM sales WHERE amount >= 40) ORDER BY id")
        assert_diff("subq_scalar_avg", pg, con,
                    "SELECT id, amount FROM sales WHERE amount > (SELECT AVG(amount) FROM sales) ORDER BY id")
        ex_rows = ok(pg, "SELECT id FROM sales WHERE EXISTS (SELECT did FROM depts WHERE did = 1) ORDER BY id")
        assert len(ex_rows["rows"]) == 8, f"EXISTS should return 8 rows: {ex_rows}"
        nex_rows = ok(pg, "SELECT id FROM sales WHERE NOT EXISTS (SELECT did FROM depts WHERE did = 999) ORDER BY id")
        assert len(nex_rows["rows"]) == 8, f"NOT EXISTS should return 8 rows: {nex_rows}"
        print("  OK exists_not_exists")

        # --- 6. PG Catalog & Session Compatibility ---
        print("[6/8] PG Catalog & Session Compatibility")
        assert ok(pg, "SELECT 1")["rows"] == [["1"]]
        assert ok(pg, "SELECT current_database()")["rows"] == [["deltadb"]]
        assert ok(pg, "SHOW server_version")["rows"][0][0].startswith("16.0")
        tbls = [r[1] for r in ok(pg, "SELECT * FROM pg_catalog.pg_tables")["rows"]]
        assert "sales" in tbls and "parents" in tbls and "children" not in tbls, f"unexpected pg_tables: {tbls}"
        ok(pg, "SET client_encoding TO 'UTF8'")
        ok(pg, "DEALLOCATE ALL")
        print(f"  OK pg_catalog ({tbls})")

        # --- 7. Fulltext BM25 Index (incl. update/delete/rollback) ---
        print("[7/8] Fulltext BM25 Index (MATCH, FTS_SCORE, update/delete/rollback)")
        ok(pg, "CREATE TABLE docs (id INT PRIMARY KEY, cat TEXT NOT NULL, body TEXT NOT NULL)")
        ok(pg, "CREATE FULLTEXT INDEX idx_docs_body ON docs (body)")
        ok(pg, "INSERT INTO docs (id, cat, body) VALUES (1, 'db', 'kuda pure database engine btree mvcc'), (2, 'db', 'database vector search bm25 ranking database'), (3, 'ui', 'browser markup signals zero vdom')")
        fts = ok(pg, "SELECT id, FTS_SCORE(body, 'database') AS s FROM docs WHERE MATCH(body, 'database') ORDER BY FTS_SCORE(body, 'database') DESC")
        assert [r[0] for r in fts["rows"]] == ["2", "1"], f"expected doc 2 > doc 1 for 'database', got {fts}"
        assert float(fts["rows"][0][1]) > float(fts["rows"][1][1])
        ok(pg, "BEGIN")
        ok(pg, "INSERT INTO docs (id, cat, body) VALUES (4, 'db', 'database ephemeral rollback test')")
        ok(pg, "ROLLBACK")
        fts_rb = ok(pg, "SELECT id FROM docs WHERE MATCH(body, 'ephemeral')")
        assert fts_rb["rows"] == [], f"FTS rollback leaked row: {fts_rb}"
        ok(pg, "UPDATE docs SET body = 'browser rendering shader' WHERE id = 1")
        fts2 = ok(pg, "SELECT id FROM docs WHERE MATCH(body, 'database')")
        assert [r[0] for r in fts2["rows"]] == ["2"], f"FTS update failed: {fts2}"
        ok(pg, "DELETE FROM docs WHERE id = 2")
        fts3 = ok(pg, "SELECT id FROM docs WHERE MATCH(body, 'database')")
        assert fts3["rows"] == [], f"FTS delete failed: {fts3}"
        print("  OK fts_bm25_update_delete_rollback")

        # --- 8. Temporal AS OF LSN + Hybrid SQL + FTS + Vector in ONE transaction ---
        print("[8/8] Temporal AS OF LSN & Hybrid Rel+FTS+Vector in ONE Transaction")
        ok(pg, "CREATE TABLE items (id INT PRIMARY KEY, cat TEXT NOT NULL, title TEXT NOT NULL)")
        ok(pg, "CREATE FULLTEXT INDEX idx_items_title ON items (title)")
        w_vec0 = ",".join(["15"] * 32)
        w_vec1 = ",".join(["0"] * 32)
        w_vec2 = ",".join(["12"] * 32)
        q_vec0 = ",".join(["1.0"] * 32)
        ok(pg, "BEGIN")
        ok(pg, "INSERT INTO items (id, cat, title) VALUES (0, 'ml', 'fast vector database'), (1, 'ml', 'slow image filter'), (2, 'web', 'fast vector markup')")
        ok(pg, f"VEC_UPSERT(0, 1.0, 1, [{w_vec0}])")
        ok(pg, f"VEC_UPSERT(1, 1.0, 1, [{w_vec1}])")
        ok(pg, f"VEC_UPSERT(2, 1.0, 1, [{w_vec2}])")
        ok(pg, "COMMIT")
        lsn1 = int(ok(pg, "SELECT current_lsn()")["rows"][0][0])
        ok(pg, "UPDATE items SET title = 'renamed item' WHERE id = 0")
        ok(pg, "DELETE FROM items WHERE id = 1")
        asof = ok(pg, f"SELECT id, title FROM items AS OF LSN {lsn1} ORDER BY id")
        assert asof["rows"] == [
            ["0", "fast vector database"],
            ["1", "slow image filter"],
            ["2", "fast vector markup"],
        ], f"AS OF LSN {lsn1} mismatch: {asof}"
        ok(pg, "UPDATE items SET title = 'fast vector database' WHERE id = 0")
        plan = ok(pg, f"EXPLAIN SELECT id, title, VEC_SCORE(id, [{q_vec0}]) AS vs, FTS_SCORE(title, 'vector') AS fs FROM items WHERE cat = 'ml' AND MATCH(title, 'vector') ORDER BY VEC_SCORE(id, [{q_vec0}]) DESC LIMIT 5")
        assert plan["rows"][0][0] == "Hybrid Rel+FTS+Vector (VecScoreRowIds)", f"unexpected plan: {plan}"
        hyb = ok(pg, f"SELECT id, title, VEC_SCORE(id, [{q_vec0}]) AS vs, FTS_SCORE(title, 'vector') AS fs FROM items WHERE cat = 'ml' AND MATCH(title, 'vector') ORDER BY VEC_SCORE(id, [{q_vec0}]) DESC LIMIT 5")
        assert [r[0] for r in hyb["rows"]] == ["0"], f"unexpected hybrid result: {hyb}"
        assert float(hyb["rows"][0][2]) > 0.0 and float(hyb["rows"][0][3]) > 0.0
        print(f"  OK temporal_as_of_lsn ({lsn1}) & hybrid_rel_fts_vec ({hyb['rows']})")

        print("WAVE2_DIFFERENTIAL_OK")
        pg.close()
    finally:
        if node is not None:
            node.kill()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
