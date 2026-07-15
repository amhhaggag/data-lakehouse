-- Spark: create namespace + Iceberg table in AIStor, then load sample data.
CREATE NAMESPACE IF NOT EXISTS sandbox.demo;

DROP TABLE IF EXISTS sandbox.demo.trips;

CREATE TABLE sandbox.demo.trips (
  trip_id          INT,
  pickup_zone      STRING,
  dropoff_zone     STRING,
  passenger_count  INT,
  trip_distance    DOUBLE,
  fare_amount      DECIMAL(10,2),
  pickup_ts        TIMESTAMP,
  written_by       STRING
) USING iceberg;

INSERT INTO sandbox.demo.trips VALUES
  (1,  'Midtown',  'Downtown', 1,  3.2, 14.50, TIMESTAMP '2026-06-01 08:14:00', 'spark'),
  (2,  'Airport',  'Midtown',  2, 12.7, 42.00, TIMESTAMP '2026-06-01 09:02:00', 'spark'),
  (3,  'Downtown', 'Brooklyn', 1,  5.4, 19.75, TIMESTAMP '2026-06-01 09:40:00', 'spark'),
  (4,  'Uptown',   'Airport',  3, 15.1, 51.30, TIMESTAMP '2026-06-01 10:05:00', 'spark'),
  (5,  'Brooklyn', 'Midtown',  1,  6.8, 22.10, TIMESTAMP '2026-06-01 10:47:00', 'spark'),
  (6,  'Midtown',  'Uptown',   2,  4.3, 16.20, TIMESTAMP '2026-06-01 11:15:00', 'spark'),
  (7,  'Airport',  'Downtown', 4, 14.9, 49.90, TIMESTAMP '2026-06-01 12:30:00', 'spark'),
  (8,  'Downtown', 'Midtown',  1,  2.9, 12.75, TIMESTAMP '2026-06-01 13:11:00', 'spark'),
  (9,  'Uptown',   'Brooklyn', 2,  8.6, 27.40, TIMESTAMP '2026-06-01 14:05:00', 'spark'),
  (10, 'Midtown',  'Airport',  1, 13.4, 45.60, TIMESTAMP '2026-06-01 15:22:00', 'spark');

SELECT '--- Spark wrote rows ---' AS marker;
SELECT count(*) AS row_count, round(sum(fare_amount),2) AS total_fare FROM sandbox.demo.trips;
