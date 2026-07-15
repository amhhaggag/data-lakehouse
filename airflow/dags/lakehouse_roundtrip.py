"""
lakehouse_roundtrip — orchestrate the cross-engine Iceberg round-trip.

Mirrors GUIDE.md, but driven by Airflow:
  1. spark_write  — Spark creates an Iceberg table and writes rows
  2. trino_write  — Trino inserts more rows into the SAME table (native Trino connection)
  3. spark_read   — Spark reads the table back, seeing both engines' rows

All three touch one physical table in MinIO AIStor:
  Spark addresses it as  sandbox.ops.orders
  Trino addresses it as  iceberg.ops.orders

Trigger it manually from the Airflow UI (schedule is None).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# Airflow reaches the Spark container the same way you do by hand: docker exec.
SPARK = "docker exec -i lakehouse-spark /opt/spark/bin/spark-sql"

default_args = {
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="lakehouse_roundtrip",
    description="Spark writes -> Trino writes -> Spark reads, one shared Iceberg table",
    schedule=None,                      # trigger manually
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["lakehouse", "iceberg", "demo"],
) as dag:

    spark_write = BashOperator(
        task_id="spark_write",
        bash_command=f"""{SPARK} <<'SQL'
CREATE NAMESPACE IF NOT EXISTS sandbox.ops;
DROP TABLE IF EXISTS sandbox.ops.orders;
CREATE TABLE sandbox.ops.orders (
  order_id   INT,
  customer   STRING,
  product    STRING,
  quantity   INT,
  price      DECIMAL(10,2),
  written_by STRING
) USING iceberg;
INSERT INTO sandbox.ops.orders VALUES
  (1, 'Alice', 'Keyboard', 2, 45.00,  'spark'),
  (2, 'Bob',   'Monitor',  1, 199.99, 'spark'),
  (3, 'Carol', 'Mouse',    3, 19.95,  'spark');
SQL
""",
    )

    # Native Trino connection (conn_id trino_default, set via AIRFLOW_CONN_TRINO_DEFAULT).
    trino_write = SQLExecuteQueryOperator(
        task_id="trino_write",
        conn_id="trino_default",
        sql="INSERT INTO iceberg.ops.orders VALUES "
            "(4, 'Dave', 'Laptop', 1, 1299.00, 'trino'), "
            "(5, 'Eve',  'Webcam', 2, 59.50,   'trino')",
    )

    spark_read = BashOperator(
        task_id="spark_read",
        bash_command=f"""{SPARK} -e "SELECT written_by, count(*) AS rows """
                     f"""FROM sandbox.ops.orders GROUP BY written_by ORDER BY written_by;" """,
    )

    spark_write >> trino_write >> spark_read
