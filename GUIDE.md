# Lakehouse Sandbox — Hands-On Usage Guide

> **First time / fresh clone?** Do the one-time setup in
> [`README.md`](./README.md#prerequisites) first — clone the repo,
> `cp .env.example .env`, and drop your AIStor license at `./minio.license`.
> Then start here.

A step-by-step, **copy-paste-only** walkthrough. Every code block below can be
pasted directly into your terminal, top to bottom. By the end you will have:

1. Confirmed the stack is running
2. Created an Iceberg table and written data **with Spark**
3. Read that same data **with Trino**
4. Written more data with Trino and read it back with Spark
5. Inspected the storage in MinIO

> Everything targets the **same physical Iceberg table** in MinIO AIStor.
> Spark addresses it as `sandbox.sales.orders`; Trino addresses it as
> `iceberg.sales.orders`. Same table, two engines.

---

## 0. Prerequisites

Run all commands from the project directory:

```bash
cd /home/ahaggag/vscode/workspace/data-lakehouse
```

If the stack is not already up, start it:

```bash
docker compose up -d minio
docker compose up mc-init
docker compose up -d trino spark
```

---

## 1. Verify everything is running

```bash
docker compose ps
```

You should see `lakehouse-minio`, `lakehouse-trino`, and `lakehouse-spark` all
`Up` (minio and trino show `healthy`). `lakehouse-mc-init` will show `Exited (0)`
— that is correct, it is a one-shot bootstrap job.

Confirm the Iceberg warehouse `sandbox` exists in AIStor:

```bash
docker exec lakehouse-minio mc alias set local http://localhost:9000 minioadmin minioadmin123
docker exec lakehouse-minio mc table warehouse ls local
```

Expected output includes:

```
Warehouses:
  sandbox
```

---

## 2. Write data with Spark

We will create a schema (`sales`), create an Iceberg table (`orders`), and insert
a few simple rows — all through `spark-sql`. Paste this **entire block**:

```bash
docker exec -i lakehouse-spark /opt/spark/bin/spark-sql <<'SQL'
-- Create the namespace (schema) if it does not exist
CREATE NAMESPACE IF NOT EXISTS sandbox.sales;

-- Fresh start for the demo table
DROP TABLE IF EXISTS sandbox.sales.orders;

-- Create an Iceberg table
CREATE TABLE sandbox.sales.orders (
  order_id    INT,
  customer    STRING,
  product     STRING,
  quantity    INT,
  price       DECIMAL(10,2),
  order_date  DATE,
  written_by  STRING
) USING iceberg;

-- Write some simple data
INSERT INTO sandbox.sales.orders VALUES
  (1, 'Alice',   'Keyboard', 2, 45.00, DATE '2026-07-01', 'spark'),
  (2, 'Bob',     'Monitor',  1, 199.99, DATE '2026-07-01', 'spark'),
  (3, 'Carol',   'Mouse',    3, 19.95, DATE '2026-07-02', 'spark'),
  (4, 'Dave',    'Laptop',   1, 1299.00, DATE '2026-07-02', 'spark'),
  (5, 'Eve',     'Webcam',   2, 59.50, DATE '2026-07-03', 'spark');

-- Confirm what Spark wrote
SELECT written_by, count(*) AS rows, round(sum(price * quantity), 2) AS revenue
FROM sandbox.sales.orders
GROUP BY written_by;
SQL
```

Expected (near the bottom of the output):

```
spark   5   1767.84
```

> First run downloads the Iceberg jars (~100 MB) — you'll see Ivy download lines.
> They are cached, so later runs are fast.

---

## 3. Read the same data with Trino

The table Spark just created is instantly visible to Trino through the shared
AIStor catalog. Paste:

```bash
docker exec -i lakehouse-trino trino --server http://localhost:8080 --catalog iceberg --schema sales <<'SQL'
SELECT order_id, customer, product, quantity, price FROM orders ORDER BY order_id;
SELECT product, sum(quantity) AS units, round(sum(price * quantity), 2) AS revenue
FROM orders
GROUP BY product
ORDER BY revenue DESC;
SQL
```

Expected: the 5 rows Spark wrote, followed by a per-product revenue summary — all
read by **Trino** from data **written by Spark**. ✅

---

## 4. Write with Trino, then read back with Spark

Now go the other direction. Insert two rows with Trino:

```bash
docker exec -i lakehouse-trino trino --server http://localhost:8080 --catalog iceberg --schema sales <<'SQL'
INSERT INTO orders VALUES
  (6, 'Frank', 'Headset',  1, 89.00, DATE '2026-07-03', 'trino'),
  (7, 'Grace', 'Docking Station', 1, 149.00, DATE '2026-07-03', 'trino');
SQL
```

Expected: `INSERT: 2 rows`.

Read the table back with Spark — it now sees Trino's rows too:

```bash
docker exec -i lakehouse-spark /opt/spark/bin/spark-sql <<'SQL'
SELECT written_by, count(*) AS rows FROM sandbox.sales.orders GROUP BY written_by ORDER BY written_by;
SELECT * FROM sandbox.sales.orders WHERE written_by = 'trino' ORDER BY order_id;
SQL
```

Expected:

```
spark   5
trino   2
```

followed by the two rows Frank/Grace that **Trino** wrote — now read by **Spark**.
That is the full round-trip: both engines reading and writing one shared Iceberg
table. ✅

---

## 5. Where is the data and metadata stored in MinIO?

Every byte lives in the MinIO AIStor object store. The **warehouse** you created
(`sandbox`) is stored as an S3 **bucket** named `sandbox`, and inside it each table
gets its own prefix containing two folders:

```
s3://sandbox/                                    ← the warehouse = an S3 bucket
   └── <table-id>/                               ← one prefix per table
         ├── data/                               ← the actual rows: Parquet files
         │     ├── 00000-0-<uuid>-0-00001.parquet     (written by Spark)
         │     └── 20260703_152710_<...>.parquet      (written by Trino)
         └── metadata/                           ← Iceberg table metadata
               ├── NNNNN-<uuid>.metadata.json    ← table state (schema, snapshot list)
               │                                    highest number = the CURRENT one
               ├── <uuid>-m0.avro                ← manifest files (list data files)
               └── snap-<snapshot-id>-<...>.avro ← manifest lists (one per commit)
```

> **The `<table-id>` prefix** is derived from the Iceberg **table UUID**, not the
> schema/table name. For example table UUID `9ef2758a-b52f-4d39-...` is stored under
> `9ef/2758ab52f4d39...`. AIStor manages this mapping; you rarely type it by hand —
> use the commands below to discover it.

> **Note:** a plain `mc ls local/` may show *nothing* — AIStor Tables warehouses are
> managed and don't appear in the generic bucket listing. Address the warehouse
> directly as `local/sandbox/`.

### 5.1 List everything the warehouse is storing
```bash
docker exec lakehouse-minio mc ls --recursive local/sandbox/
```

### 5.2 Show only the DATA files (Parquet — your actual rows)
```bash
docker exec lakehouse-minio mc ls --recursive local/sandbox/ | grep '/data/'
```

### 5.3 Show only the METADATA files (`.metadata.json` + `.avro` manifests)
```bash
docker exec lakehouse-minio mc ls --recursive local/sandbox/ | grep '/metadata/'
```

### 5.4 Find exactly where ONE table is stored
Ask Spark for the table's storage location (its prefix in the `sandbox` bucket):
```bash
docker exec -i lakehouse-spark /opt/spark/bin/spark-sql -e "DESCRIBE EXTENDED sandbox.sales.orders;" 2>/dev/null | grep -i '^Location'
```
Output looks like: `Location   s3://sandbox/9ef/2758ab52f4d39b7250538024c5178`
— that is the folder holding this table's `data/` and `metadata/`.

Then list just that table's files (replace the path with the one you got above):
```bash
docker exec lakehouse-minio mc ls --recursive local/sandbox/9ef/2758ab52f4d39b7250538024c5178/
```

### 5.5 Find the CURRENT metadata.json pointer and read it
```bash
# The pointer to the live table metadata file:
docker exec -i lakehouse-spark /opt/spark/bin/spark-sql -e \
  "SELECT file FROM sandbox.sales.orders.metadata_log_entries ORDER BY timestamp DESC LIMIT 1;" 2>/dev/null | grep 's3://'
```
Read that metadata JSON straight out of MinIO (shows schema, snapshots, etc.).
Paste the returned path with `s3://` swapped for `local/`:
```bash
docker exec lakehouse-minio mc cat local/sandbox/9ef/2758ab52f4d39b7250538024c5178/metadata/00002-49a24ca0-9bb1-4bdd-8a66-2eac3a7e86f5.metadata.json
```

### 5.6 Total size / object count of the warehouse
```bash
docker exec lakehouse-minio mc du local/sandbox/
```

### 5.7 Browse it visually
Open the **MinIO web console** and navigate into the `sandbox` bucket → your
table prefix → `data/` and `metadata/`:
```
http://localhost:39001      (login: minioadmin / minioadmin123)
```

**In short:** your rows are Parquet files under `s3://sandbox/<table-id>/data/`, and
the Iceberg metadata (schema + snapshots + manifests) is under
`s3://sandbox/<table-id>/metadata/`.

---

## 6. Explore Iceberg features (optional)

Iceberg gives you table history and snapshots for free. Try these in Spark:

```bash
docker exec -i lakehouse-spark /opt/spark/bin/spark-sql <<'SQL'
-- Snapshot history (each write is a snapshot)
SELECT committed_at, snapshot_id, operation FROM sandbox.sales.orders.snapshots ORDER BY committed_at;

-- Data files currently making up the table
SELECT file_path, record_count FROM sandbox.sales.orders.files;
SQL
```

You should see multiple snapshots — the Spark insert **and** the Trino insert each
produced one.

---

## 7. Interactive shells (optional)

Prefer a live SQL prompt instead of pasting blocks?

**Spark:**
```bash
docker exec -it lakehouse-spark /opt/spark/bin/spark-sql
```
Then, e.g.: `SELECT * FROM sandbox.sales.orders;`  (exit with `quit;`)

**Trino:**
```bash
docker exec -it lakehouse-trino trino --server http://localhost:8080 --catalog iceberg --schema sales
```
Then, e.g.: `SELECT * FROM orders;`  (exit with `quit`)

---

## 8. Clean up the demo (optional)

Remove just the demo table (keeps the rest of the sandbox):

```bash
docker exec -i lakehouse-spark /opt/spark/bin/spark-sql -e "DROP TABLE IF EXISTS sandbox.sales.orders; DROP NAMESPACE IF EXISTS sandbox.sales;"
```

Stop the whole stack (data is preserved in volumes):

```bash
docker compose stop
```

Full reset (destroys all data):

```bash
docker compose down -v
```

---

## Quick reference

| Action | Command |
|--------|---------|
| Start stack | `docker compose up -d minio && docker compose up mc-init && docker compose up -d trino spark` |
| Spark SQL (piped) | `docker exec -i lakehouse-spark /opt/spark/bin/spark-sql <<'SQL' … SQL` |
| Spark SQL (shell) | `docker exec -it lakehouse-spark /opt/spark/bin/spark-sql` |
| Trino (piped) | `docker exec -i lakehouse-trino trino --server http://localhost:8080 --catalog iceberg --schema sales <<'SQL' … SQL` |
| Trino (shell) | `docker exec -it lakehouse-trino trino --server http://localhost:8080 --catalog iceberg` |
| List warehouses | `docker exec lakehouse-minio mc table warehouse ls local` |
| Browse storage | MinIO console → http://localhost:39001 |

| Thing | Spark name | Trino name |
|-------|-----------|-----------|
| Catalog | `sandbox` | `iceberg` |
| Schema | `sandbox.sales` | `iceberg.sales` |
| Table | `sandbox.sales.orders` | `iceberg.sales.orders` |
