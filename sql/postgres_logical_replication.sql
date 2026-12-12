-- Production PostgreSQL setup (the local demo mirrors this with SQLite triggers).
-- Source: wal_level = logical, then:
CREATE PUBLICATION cdc_customers FOR TABLE customers;
-- Warehouse:
CREATE SUBSCRIPTION cdc_customers_sub
  CONNECTION 'host=source-db dbname=app user=replicator password=...'
  PUBLICATION cdc_customers;
-- dbt snapshot equivalent for SCD Type 2:
-- snapshots/dim_customer.sql  (strategy: timestamp, updated_at: updated_at)
