# Data Lakehouse Sandbox — Architecture Design Document

**Status:** Built & verified end-to-end (Spark ⇄ Trino round-trip passing)
**Last updated:** 2026-07-03
**Platform:** Linux / amd64, Docker Compose

---

## 1. Purpose & Scope

A minimal, self-contained **data lakehouse sandbox** on Docker Compose for
experimenting with Apache Iceberg tables using two query engines over a single
shared catalog. Deliberately small — only the components requested, nothing else
(no Superset, no separate metastore, no Postgres).

| Layer | Technology |
|-------|-----------|
| **Storage + Catalog** | MinIO AIStor (S3 object store **and** native Iceberg REST catalog) |
| **Compute** | Apache Spark (`spark-sql` shell) and Trino |
| **Table format** | Apache Iceberg (V3) |
| **Orchestration** | Single `docker-compose.yml` + `.env` |

The defining architectural choice: **MinIO AIStor Tables *is* the Iceberg
catalog.** There is no external Nessie / Polaris / Hive Metastore / JDBC catalog.
This collapses the classic "storage + separate catalog service + metadata DB"
stack into a single component.

---

## 2. High-Level Architecture

```
                          Docker network: "lakehouse"
 ┌───────────────────────────────────────────────────────────────────────┐
 │                                                                         │
 │   ┌───────────────────────────────────────────────────────────────┐    │
 │   │                    MinIO AIStor (single node)                  │    │
 │   │   container: lakehouse-minio                                   │    │
 │   │                                                                │    │
 │   │   • S3 object store        →  s3://<warehouse>/...  (data)     │    │
 │   │   • Iceberg REST catalog   →  http://minio:9000/_iceberg       │    │
 │   │       auth: AWS SigV4, signing-name = "s3tables"               │    │
 │   │   • Warehouse hierarchy:   warehouse → namespace → table       │    │
 │   │       warehouse = "sandbox"                                    │    │
 │   └───────▲───────────────────────────────────▲───────────────────┘    │
 │           │  REST catalog + S3 data I/O        │                        │
 │           │  (SigV4 s3tables, path-style)      │                        │
 │   ┌───────┴────────────┐            ┌──────────┴───────────┐            │
 │   │   Apache Spark     │            │       Trino 477      │            │
 │   │  lakehouse-spark   │            │   lakehouse-trino    │            │
 │   │  spark-sql shell   │            │  coordinator+worker  │            │
 │   │  catalog "sandbox" │            │  catalog "iceberg"   │            │
 │   └────────────────────┘            └──────────────────────┘            │
 │                                                                         │
 │   ┌────────────────────┐                                               │
 │   │  mc-init (one-shot) │  creates warehouse "sandbox" via `mc table`  │
 │   └────────────────────┘                                               │
 └───────────────────────────────────────────────────────────────────────┘

  Host access (3xxxx port scheme):
    MinIO S3 API + catalog  →  http://localhost:39000  (+ /_iceberg)
    MinIO Console (web UI)  →  http://localhost:39001
    Trino Web UI / HTTP     →  http://localhost:38090
    Spark UI (per session)  →  http://localhost:34040
```

---

## 3. Components

### 3.1 MinIO AIStor — storage + catalog
- **Image:** `quay.io/minio/aistor/minio:latest`
- **Role:** S3-compatible object storage *and* the Iceberg REST catalog.
- **Catalog endpoint:** `http://minio:9000/_iceberg` (served on the S3 port).
- **Authentication:** AWS Signature V4 with the **signing name `s3tables`** and an
  arbitrary non-empty region (`local`). This is the single most important detail:
  every engine must sign catalog requests with SigV4/`s3tables`.
- **Data hierarchy:** `warehouse → namespace → table`, mapping cleanly to the
  `catalog → schema → table` model of Spark/Trino. Warehouse used here: `sandbox`.
- **License:** AIStor Free-Tier license (single node), mounted read-only at
  `/minio.license` and passed via `--license`. The startup banner line
  `License: MinIO Community License` refers to the *binary's* software license and
  is expected; AIStor Tables functionality is confirmed working (warehouse
  creation + catalog operations succeed).
- **Persistence:** named Docker volume `lakehouse-minio-data` → `/data`.

### 3.2 mc-init — one-shot warehouse bootstrap
- **Image:** `quay.io/minio/aistor/mc:latest`
- Registers an `mc` alias to the MinIO server and creates the `sandbox` warehouse
  via `mc table warehouse create`. Idempotent; exits 0 and does not stay running.

### 3.3 Apache Spark — `spark-sql`
- **Image:** `apache/spark:3.5.4`
- **Usage:** interactive `spark-sql` via `docker exec` (container kept alive with
  `tail -f /dev/null`).
- **Iceberg runtime:** pulled as Spark packages on first run —
  `iceberg-spark-runtime-3.5_2.12:1.10.1` + `iceberg-aws-bundle:1.10.1`
  (cached in the `lakehouse-spark-ivy` volume so subsequent starts are fast).
- **Catalog name:** `sandbox` (`spark.sql.defaultCatalog=sandbox`), config baked
  into `/opt/spark/conf/spark-defaults.conf`.
- Runs as **root** so the mounted Ivy cache volume is writable (sandbox convenience).

### 3.4 Trino
- **Image:** `trinodb/trino:477` — **477 or newer is required** because the
  `iceberg.rest-catalog.security=SIGV4` property was introduced there (≤476 uses
  the older `sigv4-enabled=true` form).
- **Deployment:** single node (coordinator == worker), the all-in-one image default.
- **Catalog name:** `iceberg`, defined in `trino/etc/catalog/iceberg.properties`.

---

## 4. Port Map (`3xxxx` scheme)

Default service ports are prefixed with `3` for the host, avoiding collisions with
other services already on the machine. Inside the Docker network, containers use
the **native** ports (e.g. `minio:9000`).

| Service | In-container | Host (published) | Notes |
|---------|-------------|------------------|-------|
| MinIO S3 API + Iceberg catalog | 9000 | **39000** | catalog at `/_iceberg` |
| MinIO Console | 9001 | **39001** | web UI |
| Trino HTTP + Web UI | 8080 | **38090** | `38080` was already used on host → moved to `38090` |
| Spark UI | 4040 | **34040** | only live during a `spark-sql` session |

> **Collision note:** During bring-up, host port `38080` was already held by a
> pre-existing `trino` container. Ours was moved to `38090`. All host ports are
> parameterized in `.env`, so any further collision is a one-line change.

---

## 5. Connection Configuration (the critical wiring)

### 5.1 Spark → AIStor (`spark/spark-defaults.conf`)
```properties
spark.sql.catalog.sandbox                        org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.sandbox.type                   rest
spark.sql.catalog.sandbox.uri                    http://minio:9000/_iceberg
spark.sql.catalog.sandbox.warehouse              sandbox
# REST catalog auth (SigV4 / s3tables)
spark.sql.catalog.sandbox.rest.sigv4-enabled     true
spark.sql.catalog.sandbox.rest.signing-name      s3tables
spark.sql.catalog.sandbox.rest.signing-region    local
spark.sql.catalog.sandbox.rest.access-key-id     minioadmin
spark.sql.catalog.sandbox.rest.secret-access-key minioadmin123
# S3 data plane
spark.sql.catalog.sandbox.io-impl                org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.sandbox.s3.endpoint            http://minio:9000
spark.sql.catalog.sandbox.s3.path-style-access   true
```

### 5.2 Trino → AIStor (`trino/etc/catalog/iceberg.properties`)
```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://minio:9000/_iceberg
iceberg.rest-catalog.warehouse=sandbox
iceberg.rest-catalog.security=SIGV4          # Trino 477+ ; ≤476 => sigv4-enabled=true
iceberg.rest-catalog.signing-name=s3tables
iceberg.rest-catalog.vended-credentials-enabled=true
fs.native-s3.enabled=true
s3.region=local
s3.endpoint=http://minio:9000
s3.path-style-access=true
```

### 5.3 Design decisions worth calling out
- **HTTP, not HTTPS.** AIStor's docs show `https://…:9000`. A local single node
  without TLS certs serves **HTTP**, and SigV4 signing works fine over HTTP, so the
  whole stack is wired as `http://minio:9000`. Adding certs later is a localized change.
- **Path-style S3 access** is mandatory for both engines against MinIO.
- **`region = local`** — SigV4 requires *some* region; any non-empty value works.
- **Pinned Trino tag** (`477`) rather than `latest`, to guarantee the `SIGV4`
  REST-catalog property exists.

---

## 6. Data Model (sample)

- **Catalog/warehouse:** `sandbox`
- **Namespace/schema:** `demo`
- **Table:** `trips` (Iceberg)

| column | type | notes |
|--------|------|-------|
| trip_id | INT | |
| pickup_zone | STRING | |
| dropoff_zone | STRING | |
| passenger_count | INT | |
| trip_distance | DOUBLE | |
| fare_amount | DECIMAL(10,2) | |
| pickup_ts | TIMESTAMP | |
| written_by | STRING | `'spark'` or `'trino'` — makes cross-engine writes visible |

Addressed as `sandbox.demo.trips` in Spark and `iceberg.demo.trips` in Trino —
the **same physical Iceberg table** in AIStor.

---

## 7. Verified End-to-End Flow

`scripts/smoke-test.sh` runs and asserts the full round-trip (all steps passing):

| Step | Engine | Action | Verified result |
|------|--------|--------|-----------------|
| 1 | Spark | `CREATE TABLE` + `INSERT` 10 rows | 10 rows, total fare 301.50 |
| 2 | Trino | `SELECT` / aggregate | reads the same 10 rows, 301.50 |
| 3 | Trino | `INSERT` 2 rows (`written_by='trino'`) | 2 rows committed |
| 4 | Spark | `SELECT` | sees 12 rows total (10 spark + 2 trino) |

This proves: shared catalog, shared table, and **bidirectional** read/write interop
between Spark and Trino over AIStor Tables.

---

## 8. File Layout

```
data-lakehouse/
├── docker-compose.yml              # the whole stack (4 services + 2 volumes + 1 network)
├── .env                            # creds, ports, versions, warehouse name
├── minio.license                   # AIStor free-tier license (JWT)
├── ARCHITECTURE.md                 # this document
├── README.md                       # quickstart & usage
├── data/
│   └── trips.csv                   # sample dataset
├── trino/
│   └── etc/catalog/iceberg.properties
├── spark/
│   └── spark-defaults.conf
└── scripts/
    ├── init-warehouse.sh           # mc-init entrypoint (creates warehouse)
    ├── spark_write.sql             # Spark: create + insert
    ├── spark_read.sql              # Spark: read (incl. Trino's rows)
    ├── trino_read.sql              # Trino: read
    ├── trino_write.sql             # Trino: insert
    └── smoke-test.sh               # runs the full 4-step round-trip
```

---

## 9. Persistence & Lifecycle

- **Named volumes:** `lakehouse-minio-data` (object data + Iceberg metadata),
  `lakehouse-spark-ivy` (cached Iceberg jars). Data survives `down`/`up`.
- `docker compose down` stops containers but **keeps** volumes.
- `docker compose down -v` **destroys** data — full reset.
- `mc-init` is idempotent; re-running it will not clobber an existing warehouse.

---

## 10. Security Notes (sandbox posture)

This is a **sandbox**, intentionally insecure for convenience:
- Hardcoded root credentials (`minioadmin` / `minioadmin123`) in `.env`.
- Plain HTTP everywhere (no TLS).
- Trino has no authentication; MinIO uses root creds directly.

**Do not expose these ports beyond localhost or use this configuration in
production.** Hardening (TLS, scoped access keys, Trino auth, non-root Spark) is
out of scope for the sandbox but noted as the natural next step.
```
```

---

## 11. Known Constraints

- **AIStor Free-Tier = single node.** No distributed/erasure-coded deployment here.
- **Trino ≥ 477 required** for the `SIGV4` REST catalog security mode.
- **Spark first run** downloads ~107 MB of Iceberg jars (cached afterward).
- **Spark runs as root** purely so the mounted Ivy volume is writable — acceptable
  for a sandbox, revisit if hardening.
