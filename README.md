# Data Lakehouse Sandbox

A minimal Docker Compose lakehouse: **MinIO AIStor** (storage **and** native Iceberg
REST catalog) with **Apache Spark** (`spark-sql`) and **Trino** as compute engines,
all sharing one Iceberg catalog — orchestrated by **Apache Airflow**.

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the full design.

```
Spark (spark-sql) ─┐                              ┌─ catalog: sandbox.demo.trips
                   ├─►  MinIO AIStor Tables  ◄────┤
Trino ─────────────┘   (Iceberg REST @ /_iceberg) └─ catalog: iceberg.demo.trips
                          same physical table
```

## Prerequisites
- Docker + Docker Compose v2
- An AIStor free-tier license file at `./minio.license` — get one from
  [MinIO SUBNET](https://min.io/) and drop it in the repo root (git-ignored)
- Copy `.env.example` to `.env` and set `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`

## Ports (3xxxx scheme)
| Service | URL |
|---------|-----|
| MinIO Console | http://localhost:39001 (`minioadmin` / `minioadmin123`) |
| MinIO S3 API + catalog | http://localhost:39000  (catalog: `/_iceberg`) |
| Trino Web UI | http://localhost:38090 |
| Spark UI | http://localhost:34040 (only during a `spark-sql` session) |
| Airflow UI | http://localhost:38081 (`admin` / `admin`) |

> Ports are set in `.env`. `38080` was already in use on this host, so Trino uses `38090`.

## Quick start

```bash
# 1. Bring up storage/catalog and create the warehouse
docker compose up -d minio
docker compose up mc-init        # one-shot: creates the "sandbox" warehouse

# 2. Bring up the compute engines
docker compose up -d trino spark

# 3. Run the end-to-end test (Spark writes, Trino reads, Trino writes, Spark reads)
bash scripts/smoke-test.sh
```

Or just start everything at once:
```bash
docker compose up -d
docker compose up mc-init        # ensure the warehouse exists
bash scripts/smoke-test.sh
```

Expected: STEP 2 shows **10 rows**, STEP 4 shows **12 rows** (10 from Spark + 2 from Trino). ✅

## Using the engines interactively

**Spark SQL:**
```bash
docker exec -it lakehouse-spark /opt/spark/bin/spark-sql
```
```sql
SHOW NAMESPACES IN sandbox;
SELECT * FROM sandbox.demo.trips ORDER BY trip_id;
```

**Trino:**
```bash
docker exec -it lakehouse-trino trino --server http://localhost:8080 --catalog iceberg
```
```sql
SHOW SCHEMAS FROM iceberg;
SELECT pickup_zone, count(*) FROM iceberg.demo.trips GROUP BY pickup_zone;
```

**MinIO client (`mc`) — inspect the warehouse:**
```bash
docker exec lakehouse-minio mc alias set local http://localhost:9000 minioadmin minioadmin123
docker exec lakehouse-minio mc table warehouse ls local
```

## Sample data
`data/trips.csv` — a small taxi-trip dataset. The `scripts/spark_write.sql` seeds the
same rows into the Iceberg table. Each row records `written_by` (`spark` / `trino`) so
cross-engine writes are easy to see.

## Lifecycle
```bash
docker compose stop            # pause (keeps data)
docker compose up -d           # resume
docker compose down            # remove containers, KEEP volumes/data
docker compose down -v         # full reset (DESTROYS all data)
```

## Orchestration with Airflow

An **Apache Airflow** (LocalExecutor) layer schedules and runs pipelines against
the same Iceberg catalog. It drives **Trino** over a native connection and
**Spark** via `docker exec` — the same commands you run by hand.

```bash
# Airflow starts with the rest of the stack (docker compose up -d)
# UI: http://localhost:38081  (admin / admin)
```

The bundled DAG **`lakehouse_roundtrip`** demonstrates the cross-engine flow:

1. `spark_write` — Spark creates `sandbox.ops.orders` and writes 3 rows
2. `trino_write` — Trino inserts 2 more rows into the same table (native connection)
3. `spark_read` — Spark reads the table back, seeing all 5 rows

Trigger it from the UI, or from the CLI:
```bash
docker exec lakehouse-airflow-scheduler airflow dags trigger lakehouse_roundtrip
```

> DAGs live in [`airflow/dags/`](./airflow/dags/); the image (Airflow + Docker CLI +
> Trino provider) is built from [`airflow/Dockerfile`](./airflow/Dockerfile).
> `DOCKER_GID` in `.env` must match the host's Docker socket group
> (`stat -c '%g' /var/run/docker.sock`) so Airflow can `docker exec` into Spark.

## Configuration
| File | Purpose |
|------|---------|
| `.env` | credentials, host ports, image versions, warehouse name |
| `spark/spark-defaults.conf` | Spark → AIStor catalog config (SigV4 / `s3tables`) |
| `trino/etc/catalog/iceberg.properties` | Trino → AIStor catalog config |
| `scripts/*.sql` | sample DDL/DML for both engines |
| `scripts/smoke-test.sh` | full 4-step round-trip verification |
| `airflow/Dockerfile` | Airflow image (Docker CLI + Trino provider) |
| `airflow/dags/` | Airflow DAGs (e.g. `lakehouse_roundtrip`) |

## Notes
- The MinIO startup banner `License: MinIO Community License` refers to the binary's
  software license and is expected — AIStor Tables works (warehouse + catalog verified).
- Everything runs over **HTTP** (sandbox). SigV4 signing works fine without TLS.
- **Sandbox only** — hardcoded creds, no TLS, no auth. Do not expose beyond localhost.
