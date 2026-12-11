-- =====================================================================
-- CDC prerequisites for Debezium (used from Phase 3 on)
-- =====================================================================

-- Dedicated least-privilege user for Debezium
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium_pw';
GRANT USAGE  ON SCHEMA shop TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA shop TO debezium;   -- needed for the initial snapshot
ALTER DEFAULT PRIVILEGES IN SCHEMA shop GRANT SELECT ON TABLES TO debezium;

-- Dedicated user for physical streaming replication (replicas, Phase 1)
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator_pw';

-- Publication for the pgoutput logical decoding plugin.
-- publish_via_partition_root = true  -> changes to orders_2026_12 etc. are published
-- as changes to the parent table "orders", so Debezium emits ONE topic per logical table.
CREATE PUBLICATION dbz_publication
    FOR TABLE shop.customers, shop.products, shop.orders, shop.order_items, shop.payments
    WITH (publish_via_partition_root = true);

-- REPLICA IDENTITY DEFAULT (= primary key) is enough: DELETE events carry the key,
-- and Debezium's "before" image will contain the PK columns.
-- Switch to FULL if you want full before-images in Bronze (costs more WAL):
-- ALTER TABLE shop.customers REPLICA IDENTITY FULL;
