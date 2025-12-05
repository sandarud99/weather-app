-- Task 2.2.2: Seasonal evapotranspiration using Pig

-- Load location data
location_data = LOAD '/weather/raw/location/locationData.csv' 
    USING PigStorage(',') 
    AS (location_id:int, 
        latitude:double, 
        longitude:double, 
        elevation:int, 
        utc_offset:int, 
        timezone:chararray, 
        city_name:chararray);

location_data = FILTER location_data BY location_id IS NOT NULL;

-- Load weather data
weather_data = LOAD '/weather/raw/weather/weatherData.csv' 
    USING PigStorage(',') 
    AS (location_id:int, 
        date:chararray, 
        weather_code:int, 
        temp_max:double, 
        temp_mean:double, 
        temp_min:double,
        app_temp_max:double, 
        app_temp_mean:double, 
        app_temp_min:double,
        daylight:double, 
        sunshine:double, 
        precip_sum:double, 
        rain_sum:double,
        precip_hours:double, 
        wind_speed:double, 
        wind_gusts:double,
        wind_dir:int, 
        radiation:double, 
        evapotranspiration:double,
        sunrise:chararray, 
        sunset:chararray);

-- Filter valid data
weather_filtered = FILTER weather_data BY 
    evapotranspiration IS NOT NULL AND 
    evapotranspiration > 0 AND 
    evapotranspiration < 20 AND
    location_id IS NOT NULL AND
    date IS NOT NULL;

-- Extract year and month from date (format: M/D/YYYY)
weather_with_date = FOREACH weather_filtered GENERATE
    location_id,
    date,
    SUBSTRING(date, LAST_INDEX_OF(date, '/', 0), 10) AS year,
    SUBSTRING(date, 0, INDEXOF(date, '/', 0)) AS month,
    evapotranspiration;

-- Determine season based on month
weather_with_season = FOREACH weather_with_date GENERATE
    location_id,
    year,
    month,
    (int)month >= 4 AND (int)month <= 8 ? 'April-August (Yala)' : 'September-March (Maha)' AS season,
    evapotranspiration;

-- Join with location data
joined_data = JOIN weather_with_season BY location_id, location_data BY location_id;

-- Group by city, year, and season
grouped_data = GROUP joined_data BY (
    location_data::city_name,
    weather_with_season::year,
    weather_with_season::season
);

-- Calculate