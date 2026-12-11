-- =====================================================================
-- Settings required by pg_rewind (re-joining a failed primary as a replica).
-- They MUST be persisted in postgresql.auto.conf (ALTER SYSTEM), not only passed with -c:
-- pg_rewind first runs crash recovery in single-user mode, which ignores command-line flags.
--   wal_log_hints = on   -> pg_rewind can detect every changed data block
--   wal_keep_size = 1GB  -> WAL back to the last common checkpoint is still on disk
--   wal_level = logical  -> a node holding the logical failover slot debezium_slot can start in single-user mode
-- Replicas cloned with pg_basebackup inherit postgresql.auto.conf.
-- On an EXISTING cluster use: .\scripts\pg_enable_rewind.ps1
-- =====================================================================
ALTER SYSTEM SET wal_log_hints = on;
ALTER SYSTEM SET wal_keep_size = '1GB';
ALTER SYSTEM SET wal_level = 'logical';
