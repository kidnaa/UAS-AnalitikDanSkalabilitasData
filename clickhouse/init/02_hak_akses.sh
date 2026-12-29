#!/bin/bash
# Dua akun terpisah: Spark menulis, dashboard hanya membaca.
set -e
clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<SQL
CREATE USER IF NOT EXISTS spark_penulis IDENTIFIED BY '${SANDI_PENULIS}';
GRANT SELECT, INSERT ON kantin.penjualan    TO spark_penulis;
GRANT SELECT, INSERT ON kantin.menu         TO spark_penulis;
GRANT SELECT, INSERT ON kantin.metrik_batch TO spark_penulis;

CREATE USER IF NOT EXISTS dashboard_pembaca IDENTIFIED BY '${SANDI_PEMBACA}';
GRANT SELECT ON kantin.penjualan   TO dashboard_pembaca;
GRANT SELECT ON kantin.menu        TO dashboard_pembaca;
GRANT SELECT ON kantin.v_penjualan TO dashboard_pembaca;

-- Penanda untuk healthcheck: dibuat paling akhir
CREATE VIEW IF NOT EXISTS kantin.siap AS SELECT 1 AS ok;
SQL
