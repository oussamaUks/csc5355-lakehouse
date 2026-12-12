-- =====================================================================
-- Read-only monitoring role for the lakehouse exporter (Phase 8).
-- pg_monitor = built-in role that can read pg_stat_replication, pg_stat_* and WAL positions,
-- but no table data. On an EXISTING cluster this is run by scripts/monitoring_init_db.ps1.
-- =====================================================================
SELECT 'CREATE ROLE monitor WITH LOGIN PASSWORD ''monitor_pw'' IN ROLE pg_monitor'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'monitor')\gexec
