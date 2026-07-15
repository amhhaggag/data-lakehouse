-- Trino: read the Iceberg table that Spark created (same AIStor catalog).
SELECT count(*) AS row_count, round(sum(fare_amount), 2) AS total_fare
FROM iceberg.demo.trips;

SELECT pickup_zone, count(*) AS trips, round(avg(fare_amount), 2) AS avg_fare
FROM iceberg.demo.trips
GROUP BY pickup_zone
ORDER BY trips DESC, pickup_zone;
