#!/bin/bash

# Shell script to run all Task 2 analyses
# Make executable: chmod +x run_commands.sh

echo "================================"
echo "Weather Data Analysis Pipeline"
echo "================================"

# Set variables
HADOOP_HOME=/usr/local/hadoop
SPARK_HOME=/usr/local/spark
HIVE_HOME=/usr/local/hive

# 1. Upload data to HDFS (if not already uploaded)
echo -e "\n[1/6] Uploading data to HDFS..."
hdfs dfs -mkdir -p /weather/raw/location
hdfs dfs -mkdir -p /weather/raw/weather
hdfs dfs -put locationData.csv /weather/raw/location/
hdfs dfs -put weatherData.csv /weather/raw/weather/

# 2. Run MapReduce jobs
echo -e "\n[2/6] Running MapReduce analysis..."

# Compile MapReduce code (if using Maven)
cd mapreduce
mvn clean package
cd ..

# Run monthly aggregation
hadoop jar mapreduce/target/weather-analysis-1.0.jar \
    com.weather.analysis.WeatherAnalysisDriver \
    /weather/raw/weather/weatherData.csv \
    /weather/raw/location/locationData.csv \
    /weather/results/mapreduce_monthly_aggregates

# Run max precipitation
hadoop jar mapreduce/target/weather-analysis-1.0.jar \
    com.weather.analysis.MaxPrecipitationDriver \
    /weather/raw/weather/weatherData.csv \
    /weather/results/mapreduce_max_precipitation

echo "MapReduce jobs completed!"

# 3. Run Hive queries
echo -e "\n[3/6] Running Hive analysis..."
hive -f hive/create_tables.hql
hive -f hive/top_temperate_cities.hql
hive -f hive/seasonal_evapotranspiration.hql
echo "Hive queries completed!"

# 4. Run Pig scripts (optional)
echo -e "\n[4/6] Running Pig analysis..."
pig -f pig/top_temperate_cities.pig
pig -f pig/seasonal_evapotranspiration.pig
echo "Pig scripts completed!"

# 5. Run Spark analyses
echo -e "\n[5/6] Running Spark analysis..."
spark-submit \
    --master yarn \
    --deploy-mode client \
    --num-executors 4 \
    --executor-memory 2G \
    --executor-cores 2 \
    spark/radiation_analysis.py

spark-submit \
    --master yarn \
    --deploy-mode client \
    --num-executors 4 \
    --executor-memory 2G \
    --executor-cores 2 \
    spark/weekly_max_temps.py

echo "Spark jobs completed!"

# 6. Retrieve results
echo -e "\n[6/6] Retrieving results..."
hdfs dfs -mkdir -p /weather/results/exports
hdfs dfs -getmerge /weather/results/mapreduce_monthly_aggregates results_monthly_agg.txt
hdfs dfs -getmerge /weather/results/mapreduce_max_precipitation results_max_precip.txt
hdfs dfs -getmerge /weather/results/radiation_analysis results_radiation.csv
hdfs dfs -getmerge /weather/results/weekly_max_temps_hottest_months results_weekly_temps.csv

echo -e "\n================================"
echo "All analyses completed!"
echo "Results saved in current directory"
echo "================================"