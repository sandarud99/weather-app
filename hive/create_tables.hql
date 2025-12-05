-- Create Hive tables for weather analysis
-- Run this first to set up the schema

-- Create database
CREATE DATABASE IF NOT EXISTS weather_db;
USE weather_db;

-- Drop tables if they exist (for re-run)
DROP TABLE IF EXISTS location_data;
DROP TABLE IF EXISTS weather_data;

-- Create location table
CREATE EXTERNAL TABLE location_data (
    location_id INT,
    latitude DOUBLE,
    longitude DOUBLE,
    elevation INT,
    utc_offset_timezone INT,
    timezone STRING,
    city_name STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/weather/raw/location/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Create weather table
CREATE EXTERNAL TABLE weather_data (
    location_id INT,
    date_string STRING,
    weather_code INT,
    temperature_2m_max DOUBLE,
    temperature_2m_mean DOUBLE,
    temperature_2m_min DOUBLE,
    apparent_temperature_max DOUBLE,
    apparent_temperature_mean DOUBLE,
    apparent_temperature_min DOUBLE,
    daylight_duration DOUBLE,
    sunshine_hours DOUBLE,
    precipitation_sum DOUBLE,
    rain_sum DOUBLE,
    precipitation_hours DOUBLE,
    wind_speed_10m_max DOUBLE,
    wind_gusts_10m_max DOUBLE,
    wind_direction_10m_dominant INT,
    shortwave_radiation_sum DOUBLE,
    et0_fao_evapotranspiration DOUBLE,
    sunrise STRING,
    sunset STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/weather/raw/weather/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Verify tables created
SHOW TABLES;

-- Check sample data
SELECT COUNT(*) as location_count FROM location_data;
SELECT COUNT(*) as weather_record_count FROM weather_data;

-- Show sample records
SELECT * FROM location_data LIMIT 5;
SELECT * FROM weather_data LIMIT 5;