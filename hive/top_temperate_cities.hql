-- Task 2.2.1: Rank top 10 most temperate cities
-- Most temperate = lowest average maximum temperatures

USE weather_db;

-- Create output table for results
DROP TABLE IF EXISTS top_temperate_cities;
CREATE TABLE top_temperate_cities (
    city_name STRING,
    avg_max_temperature DOUBLE,
    temperature_rank INT
)
STORED AS ORC;

-- Calculate and insert results
INSERT INTO TABLE top_temperate_cities
SELECT 
    l.city_name,
    ROUND(AVG(w.temperature_2m_max), 2) AS avg_max_temperature,
    RANK() OVER (ORDER BY AVG(w.temperature_2m_max) ASC) AS temperature_rank
FROM weather_data w
JOIN location_data l ON w.location_id = l.location_id
WHERE w.temperature_2m_max IS NOT NULL 
  AND w.temperature_2m_max > 0
  AND w.temperature_2m_max < 50  -- Sanity check for Sri Lanka
GROUP BY l.city_name
ORDER BY avg_max_temperature ASC
LIMIT 10;

-- Display results
SELECT 
    temperature_rank,
    city_name,
    avg_max_temperature
FROM top_temperate_cities
ORDER BY temperature_rank;

-- Additional analysis: Show temperature range
SELECT 
    l.city_name,
    ROUND(AVG(w.temperature_2m_max), 2) AS avg_max_temp,
    ROUND(AVG(w.temperature_2m_min), 2) AS avg_min_temp,
    ROUND(AVG(w.temperature_2m_max) - AVG(w.temperature_2m_min), 2) AS temp_range
FROM weather_data w
JOIN location_data l ON w.location_id = l.location_id
WHERE w.temperature_2m_max IS NOT NULL 
  AND w.temperature_2m_min IS NOT NULL
GROUP BY l.city_name
ORDER BY avg_max_temp ASC
LIMIT 10;