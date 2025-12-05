-- Task 2.2.2: Calculate average evapotranspiration for agricultural seasons
-- Season 1: September to March (Maha season)
-- Season 2: April to August (Yala season)

USE weather_db;

-- Create helper UDF for date parsing if needed
-- For this query, we'll use string manipulation

-- Create output table
DROP TABLE IF EXISTS seasonal_evapotranspiration;
CREATE TABLE seasonal_evapotranspiration (
    city_name STRING,
    year INT,
    agricultural_season STRING,
    avg_evapotranspiration DOUBLE,
    min_evapotranspiration DOUBLE,
    max_evapotranspiration DOUBLE,
    record_count INT
)
STORED AS ORC;

-- Calculate seasonal evapotranspiration
INSERT INTO TABLE seasonal_evapotranspiration
SELECT 
    l.city_name,
    CAST(SPLIT(w.date_string, '/')[2] AS INT) AS year,
    CASE 
        WHEN CAST(SPLIT(w.date_string, '/')[0] AS INT) BETWEEN 4 AND 8 
        THEN 'April-August (Yala)'
        ELSE 'September-March (Maha)'
    END AS agricultural_season,
    ROUND(AVG(w.et0_fao_evapotranspiration), 2) AS avg_evapotranspiration,
    ROUND(MIN(w.et0_fao_evapotranspiration), 2) AS min_evapotranspiration,
    ROUND(MAX(w.et0_fao_evapotranspiration), 2) AS max_evapotranspiration,
    COUNT(*) AS record_count
FROM weather_data w
JOIN location_data l ON w.location_id = l.location_id
WHERE w.et0_fao_evapotranspiration IS NOT NULL
  AND w.et0_fao_evapotranspiration > 0
  AND w.et0_fao_evapotranspiration < 20  -- Sanity check
  AND w.date_string IS NOT NULL
  AND w.date_string NOT LIKE '%#%'  -- Filter out corrupted dates
GROUP BY 
    l.city_name,
    CAST(SPLIT(w.date_string, '/')[2] AS INT),
    CASE 
        WHEN CAST(SPLIT(w.date_string, '/')[0] AS INT) BETWEEN 4 AND 8 
        THEN 'April-August (Yala)'
        ELSE 'September-March (Maha)'
    END;

-- Display results ordered by city and year
SELECT 
    city_name,
    year,
    agricultural_season,
    avg_evapotranspiration,
    record_count
FROM seasonal_evapotranspiration
ORDER BY city_name, year, agricultural_season
LIMIT 50;

-- Summary: Compare seasons
SELECT 
    city_name,
    agricultural_season,
    ROUND(AVG(avg_evapotranspiration), 2) AS overall_avg_evap,
    MIN(year) AS first_year,
    MAX(year) AS last_year
FROM seasonal_evapotranspiration
GROUP BY city_name, agricultural_season
ORDER BY city_name, agricultural_season;

-- Additional insight: Which districts have highest seasonal variation
SELECT 
    city_name,
    ROUND(MAX(avg_evapotranspiration) - MIN(avg_evapotranspiration), 2) AS seasonal_variation
FROM seasonal_evapotranspiration
GROUP BY city_name
ORDER BY seasonal_variation DESC
LIMIT 10;