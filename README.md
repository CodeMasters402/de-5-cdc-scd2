# DE-5 · CDC + SCD Type 2 Warehouse

Every source-database change captured and replayed into a warehouse dimension
with full history — no Debezium, no Kafka.

![SCD2 dimension](assets/dashboard.png)

## Business problem
Overwriting customer rows destroys history: you can no longer answer "what
segment was this customer in last quarter?" CDC + SCD Type 2 keeps every
version with `valid_from` / `valid_to` / `is_current`.

## Architecture
`customers` (source) → change-capture triggers → `change_log` (replication
stream, before/after JSON) → watermark replay → `dim_customer` SCD2.
Production PostgreSQL publication/subscription DDL: `sql/postgres_logical_replication.sql`
(the local demo mirrors logical replication with SQLite triggers, since this
VM has no Postgres server — stated plainly, not hidden).

## Key results (real run, `reports/stats.json`)
- 13 changes captured and applied (inserts, tracked updates, a no-op update, a delete, a late insert)
- 11 dimension versions, 5 current rows; deleted customer closed with no current row
- No-op tracked update creates no new version; replay is idempotent (0 applied on re-run)
- Tests: 5/5 passed (`python3 -m unittest discover -s tests`)

## Run
```bash
python3 run_pipeline.py
python3 -m unittest discover -s tests -v
```
Stdlib only. What I would improve next: run against real PostgreSQL logical
replication, dbt snapshot model, schema-evolution handling.
