-- Spark: read the table (should include any rows Trino inserted).
SELECT '--- Spark reads sandbox.demo.trips ---' AS marker;

SELECT written_by, count(*) AS rows, round(sum(fare_amount),2) AS total_fare
FROM sandbox.demo.trips
GROUP BY written_by
ORDER BY written_by;

SELECT '--- Rows written by Trino (as seen from Spark) ---' AS marker;
SELECT * FROM sandbox.demo.trips WHERE written_by = 'trino' ORDER BY trip_id;
