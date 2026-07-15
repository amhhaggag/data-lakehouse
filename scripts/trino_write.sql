-- Trino: write a new row into the SAME Iceberg table Spark created.
-- Proves round-trip interop: Spark-created table, Trino-inserted data.
INSERT INTO iceberg.demo.trips
  (trip_id, pickup_zone, dropoff_zone, passenger_count, trip_distance, fare_amount, pickup_ts, written_by)
VALUES
  (101, 'Queens',   'Midtown',  2,  9.9, 31.25, TIMESTAMP '2026-06-02 07:30:00', 'trino'),
  (102, 'Midtown',  'Queens',   1,  9.7, 30.10, TIMESTAMP '2026-06-02 18:05:00', 'trino');
