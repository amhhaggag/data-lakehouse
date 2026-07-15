#!/usr/bin/env bash
# End-to-end verification of the lakehouse:
#   1. Spark  -> CREATE TABLE + INSERT   (writer #1)
#   2. Trino  -> SELECT                   (reads Spark's data)
#   3. Trino  -> INSERT                    (writer #2, same table)
#   4. Spark  -> SELECT                    (reads Trino's data)
# Run from the project root:  bash scripts/smoke-test.sh
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SPARK="docker exec lakehouse-spark /opt/spark/bin/spark-sql"
TRINO="docker exec -i lakehouse-trino trino --server http://localhost:8080 --catalog iceberg --schema demo"

line() { printf '\n\033[1;36m======== %s ========\033[0m\n' "$1"; }

line "STEP 1/4  Spark: create Iceberg table + insert 10 rows"
$SPARK -f /scripts/spark_write.sql

line "STEP 2/4  Trino: read the table Spark just created"
$TRINO < "$HERE/trino_read.sql"

line "STEP 3/4  Trino: insert 2 new rows into the same table"
$TRINO < "$HERE/trino_write.sql"
echo "Trino insert committed."

line "STEP 4/4  Spark: read back — should now see Trino's rows too"
$SPARK -f /scripts/spark_read.sql

line "RESULT"
echo "If STEP 2 showed 10 rows and STEP 4 shows 12 rows (10 spark + 2 trino),"
echo "the lakehouse round-trip works across BOTH engines. ✅"
