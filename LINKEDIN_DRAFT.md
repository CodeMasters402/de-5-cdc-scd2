Built DE-5: change data capture into an SCD Type 2 warehouse dimension.
Every insert, update and delete is captured to a change log with before/after
JSON, then replayed through a watermark into dim_customer with valid_from /
valid_to / is_current. In the demo run, 13 captured changes became 11 history
versions with 5 current rows; a no-op update correctly created no new version,
a delete closed the row, and replaying the stream applied 0 changes
(idempotent). Production PostgreSQL logical-replication DDL is included; the
local demo mirrors it with SQLite triggers. Tests 5/5. #DataEngineering #CDC #PostgreSQL
