import sqlite3, os, json
from src.cdc import init_source, init_warehouse, apply_changes, seed_and_mutate

os.makedirs("data", exist_ok=True)
for f in ["data/source.db", "data/warehouse.db"]:
    if os.path.exists(f): os.remove(f)
src = sqlite3.connect("data/source.db"); wh = sqlite3.connect("data/warehouse.db")
init_source(src); init_warehouse(wh)
seed_and_mutate(src)
n = apply_changes(src, wh)
again = apply_changes(src, wh)  # idempotent replay
hist = wh.execute("SELECT customer_id,name,city,segment,is_current FROM dim_customer ORDER BY customer_id,surrogate_key").fetchall()
stats = {
    "changes_captured": src.execute("SELECT COUNT(*) FROM change_log").fetchone()[0],
    "changes_applied": n, "replay_applied": again,
    "dim_rows": len(hist),
    "current_rows": sum(r[4] for r in hist),
    "versions_per_customer": {str(cid): sum(1 for r in hist if r[0] == cid) for cid in sorted({r[0] for r in hist})},
}
os.makedirs("reports", exist_ok=True)
json.dump(stats, open("reports/stats.json", "w"), indent=2)
print(json.dumps(stats, indent=2))
for r in hist: print(r)
