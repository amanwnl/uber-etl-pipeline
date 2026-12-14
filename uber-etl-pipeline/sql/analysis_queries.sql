-- Business questions answered on top of the star schema.

-- 1. Monthly rides, revenue and average fare, with month-over-month growth (CTE + window function)
WITH monthly AS (
    SELECT d.year, d.month,
           COUNT(*)                     AS rides,
           ROUND(SUM(f.fare_amount), 2) AS total_fare,
           ROUND(AVG(f.fare_amount), 2) AS avg_fare
    FROM fact_rides f
    JOIN dim_date d USING (date_key)
    GROUP BY d.year, d.month
)
SELECT *,
       ROUND(100.0 * (total_fare - LAG(total_fare) OVER (ORDER BY year, month))
             / NULLIF(LAG(total_fare) OVER (ORDER BY year, month), 0), 2) AS mom_growth_pct
FROM monthly
ORDER BY year, month;

-- 2. Demand and fares by hour of day
SELECT t.hour, t.time_bucket, t.is_peak,
       COUNT(*) AS rides,
       ROUND(AVG(f.fare_amount), 2) AS avg_fare,
       ROUND(AVG(f.fare_per_km), 2) AS avg_fare_per_km
FROM fact_rides f
JOIN dim_time t USING (hour)
GROUP BY t.hour, t.time_bucket, t.is_peak
ORDER BY t.hour;

-- 3. Weekday vs weekend
SELECT d.is_weekend,
       COUNT(*) AS rides,
       ROUND(AVG(f.fare_amount), 2)  AS avg_fare,
       ROUND(AVG(f.distance_km), 2)  AS avg_distance_km
FROM fact_rides f
JOIN dim_date d USING (date_key)
GROUP BY d.is_weekend;

-- 4. Peak vs off-peak fare per km
SELECT t.is_peak,
       ROUND(AVG(f.fare_per_km), 2) AS avg_fare_per_km,
       COUNT(*) AS rides
FROM fact_rides f
JOIN dim_time t USING (hour)
GROUP BY t.is_peak;

-- 5. Busiest hour in each month (window function: RANK)
WITH hourly AS (
    SELECT d.year, d.month, f.hour, COUNT(*) AS rides
    FROM fact_rides f
    JOIN dim_date d USING (date_key)
    GROUP BY d.year, d.month, f.hour
), ranked AS (
    SELECT *, RANK() OVER (PARTITION BY year, month ORDER BY rides DESC) AS rnk
    FROM hourly
)
SELECT year, month, hour AS busiest_hour, rides
FROM ranked
WHERE rnk = 1
ORDER BY year, month;

-- 6. Fare by passenger count
SELECT passenger_count,
       COUNT(*) AS rides,
       ROUND(AVG(fare_amount), 2) AS avg_fare
FROM fact_rides
GROUP BY passenger_count
ORDER BY passenger_count;
