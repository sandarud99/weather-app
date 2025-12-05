-- Task 2.2.1: Top 10 most temperate cities using Pig
-- Alternative to Hive for the same analysis

-- Register any required JARs (if needed)
-- REGISTER /path/to/piggybank.jar;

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

-- Skip header (first line is header)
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

-- Filter out header and null values
weather_filtered = FILTER weather_data BY 
    temp_max IS NOT NULL AND 
    temp_max > 0 AND 
    temp_max < 50 AND
    location_id IS NOT NULL;

-- Join weather data with location data
joined_data = JOIN weather_filtered BY location_id, location_data BY location_id;

-- Group by city name
grouped_by_city = GROUP joined_data BY location_data::city_name;

-- Calculate average maximum temperature per city
avg_temps = FOREACH grouped_by_city GENERATE 
    group AS city_name,
    ROUND(AVG(joined_data.temp_max) * 100) / 100 AS avg_max_temp;

-- Sort by temperature (ascending for most temperate)
sorted_temps = ORDER avg_temps BY avg_max_temp ASC;

-- Get top 10
top_10 = LIMIT sorted_temps 10;

-- Add rank
ranked_top_10 = RANK top_10;

-- Format output
final_output = FOREACH ranked_top_10 GENERATE 
    rank_top_10 AS temperature_rank,
    city_name,
    avg_max_temp AS avg_max_temperature;

-- Store results
STORE final_output INTO '/weather/results/pig_top_temperate_cities' 
    USING PigStorage(',');

-- Display results
DUMP final_output;