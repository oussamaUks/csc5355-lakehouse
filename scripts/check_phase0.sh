#!/usr/bin/env bash
# Phase 0 smoke test: schema present, partitions routed, data flowing.
set -euo pipefail
PSQL="docker exec -i pg-primary psql -U postgres -d atlasshop -At -c"
echo "Host: $(hostname)  Date: $(date)"
echo "--- tables / publication"
$PSQL "SELECT string_agg(tablename, ', ') FROM pg_publication_tables WHERE pubname='dbz_publication'"
echo "--- wal_level: $($PSQL 'SHOW wal_level')"
echo "--- row counts"
$PSQL "SELECT 'customers', count(*) FROM shop.customers UNION ALL SELECT 'products', count(*) FROM shop.products UNION ALL SELECT 'orders', count(*) FROM shop.orders UNION ALL SELECT 'order_items', count(*) FROM shop.order_items UNION ALL SELECT 'payments', count(*) FROM shop.payments"
echo "--- orders per partition (last 4)"
$PSQL "SELECT tableoid::regclass, count(*) FROM shop.orders GROUP BY 1 ORDER BY 1 DESC LIMIT 4"
echo "--- orders by status"
$PSQL "SELECT status, count(*) FROM shop.orders GROUP BY 1 ORDER BY 2 DESC"
