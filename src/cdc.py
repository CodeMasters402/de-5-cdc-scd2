"""CDC + SCD Type 2 engine.

Local engine: SQLite source DB with change-capture triggers writing every
INSERT/UPDATE/DELETE to a change_log (the logical-replication stream).
Warehouse: dim_customer SCD Type 2 (valid_from/valid_to/is_current).
Production PostgreSQL publication/subscription DDL lives in sql/.
"""
import sqlite3, json
from datetime import datetime, timezone

TRACKED = ["name", "city", "segment", "email"]

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def init_source(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS customers(
      customer_id INTEGER PRIMARY KEY, name TEXT, city TEXT,
      segment TEXT, email TEXT, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS change_log(
      seq INTEGER PRIMARY KEY AUTOINCREMENT, op TEXT, customer_id INTEGER,
      before_json TEXT, after_json TEXT, captured_at TEXT);
    """)
    for op, old, new in [("INSERT", None, "NEW"), ("UPDATE", "OLD", "NEW"), ("DELETE", "OLD", None)]:
        def js(alias):
            if not alias: return "NULL"
            cols = ",".join(f"'{c}',{alias}.{c}" for c in ["customer_id"]+TRACKED)
            return f"json_object({cols})"
        cid = (new or old) + ".customer_id"
        db.execute(f"""CREATE TRIGGER IF NOT EXISTS trg_cust_{op.lower()}
          AFTER {op} ON customers BEGIN
          INSERT INTO change_log(op,customer_id,before_json,after_json,captured_at)
          VALUES('{op}',{cid},{js(old)},{js(new)},strftime('%Y-%m-%dT%H:%M:%S+00:00','now'));
          END""")
    db.commit()

def init_warehouse(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS dim_customer(
      surrogate_key INTEGER PRIMARY KEY AUTOINCREMENT,
      customer_id INTEGER, name TEXT, city TEXT, segment TEXT, email TEXT,
      valid_from TEXT, valid_to TEXT, is_current INTEGER, source_seq INTEGER);
    CREATE TABLE IF NOT EXISTS cdc_watermark(last_seq INTEGER);
    INSERT INTO cdc_watermark SELECT 0 WHERE NOT EXISTS(SELECT 1 FROM cdc_watermark);
    """)
    db.commit()

def apply_changes(src, wh):
    """Replay change_log rows after watermark into SCD2 dim. Returns count."""
    last = wh.execute("SELECT last_seq FROM cdc_watermark").fetchone()[0]
    rows = src.execute(
        "SELECT seq,op,customer_id,after_json,captured_at FROM change_log WHERE seq>? ORDER BY seq",
        (last,)).fetchall()
    applied = 0
    for seq, op, cid, after_json, ts in rows:
        cur = wh.execute(
            "SELECT surrogate_key,name,city,segment,email FROM dim_customer WHERE customer_id=? AND is_current=1",
            (cid,)).fetchone()
        if op == "DELETE":
            if cur:
                wh.execute("UPDATE dim_customer SET valid_to=?,is_current=0 WHERE surrogate_key=?", (ts, cur[0]))
        else:
            after = json.loads(after_json)
            vals = tuple(after[c] for c in TRACKED)
            if cur and tuple(cur[1:]) == vals:
                pass  # no tracked change -> no new version
            else:
                if cur:
                    wh.execute("UPDATE dim_customer SET valid_to=?,is_current=0 WHERE surrogate_key=?", (ts, cur[0]))
                wh.execute(
                    "INSERT INTO dim_customer(customer_id,name,city,segment,email,valid_from,valid_to,is_current,source_seq)"
                    " VALUES(?,?,?,?,?,?,NULL,1,?)", (cid, *vals, ts, seq))
        wh.execute("UPDATE cdc_watermark SET last_seq=?", (seq,))
        applied += 1
    wh.commit()
    return applied

def seed_and_mutate(src):
    """Deterministic demo workload: inserts, tracked updates, a no-op update, a delete."""
    people = [
        (1, "Ayesha Khan", "Lahore", "retail", "ayesha@example.com"),
        (2, "Bilal Ahmed", "Karachi", "retail", "bilal@example.com"),
        (3, "Chen Wei", "Islamabad", "wholesale", "chen@example.com"),
        (4, "Dana Smith", "Lahore", "retail", "dana@example.com"),
        (5, "Elias Roth", "Karachi", "enterprise", "elias@example.com"),
    ]
    src.executemany("INSERT INTO customers VALUES(?,?,?,?,?,?)",
                    [(i, n, c, s, e, now()) for i, n, c, s, e in people])
    src.commit()
    # tracked changes -> new SCD2 versions
    src.execute("UPDATE customers SET city='Islamabad' WHERE customer_id=1")   # moved
    src.execute("UPDATE customers SET segment='wholesale' WHERE customer_id=2") # upgraded
    src.execute("UPDATE customers SET email='dana.smith@example.com' WHERE customer_id=4")
    src.execute("UPDATE customers SET city='Lahore' WHERE customer_id=5")       # moved
    src.execute("UPDATE customers SET segment='enterprise' WHERE customer_id=1")# upgraded again
    # no-op tracked update -> captured, but no new version
    src.execute("UPDATE customers SET name=name WHERE customer_id=3")
    # delete -> close current row
    src.execute("DELETE FROM customers WHERE customer_id=4")
    # late insert
    src.execute("INSERT INTO customers VALUES(6,'Farah Noor','Multan','retail','farah@example.com',?)", (now(),))
    src.commit()
