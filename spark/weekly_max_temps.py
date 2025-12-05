from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import *

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Weekly Maximum Temperature Analysis") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

print("=" * 80)
print("TASK 2.3.2: Weekly Maximum Temperature for Hottest Months")
print("=" * 80)

# Load location data
print("\n[1/7] Loading location data...")
location_df = spark.read.option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/weather/raw/location/locationData.csv")

print(f"Loaded {location_df.count()} locations")

# Load weather data
print("\n[2/7] Loading weather data...")
weather_df = spark.read.option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/weather/raw/weather/weatherData.csv")

print(f"Loaded {weather_df.count()} weather records")

# Parse dates and extract time components
print("\n[3/7] Parsing dates...")
weather_df = weather_df.withColumn(
    "parsed_date",
    to_date(col("date"), "M/d/yyyy")
).filter(
    col("parsed_date").isNotNull()
)

weather_df = weather_df.withColumn("year", year(col("parsed_date"))) \
                       .withColumn("month", month(col("parsed_date"))) \
                       .withColumn("week", weekofyear(col("parsed_date")))

# Join with location data
print("\n[4/7] Joining with location data...")
weather_with_location = weather_df.join(
    location_df.select("location_id", "city_name"),
    "location_id",
    "left"
)

# Filter valid temperature data
weather_clean = weather_with_location.filter(
    (col("temperature_2m_max").isNotNull()) &
    (col("temperature_2m_max") > 0) &
    (col("temperature_2m_max") < 50)
)

print(f"Clean records: {weather_clean.count()}")

# Step 1: Find hottest month for each district-year combination
print("\n[5/7] Finding hottest months for each district-year...")
monthly_avg_temps = weather_clean.groupBy("city_name", "year", "month") \
    .agg(
        avg("temperature_2m_max").alias("avg_max_temp"),
        max("temperature_2m_max").alias("max_temp_in_month"),
        count("*").alias("days_in_month")
    )

# Rank months by temperature within each district-year
window_spec = Window.partitionBy("city_name", "year").orderBy(desc("avg_max_temp"))

hottest_months = monthly_avg_temps.withColumn(
    "temp_rank",
    row_number().over(window_spec)
).filter(
    col("temp_rank") == 1  # Get only the hottest month
).select("city_name", "year", "month", "avg_max_temp", "max_temp_in_month")

print("\nHottest months per district-year:")
hottest_months.orderBy("city_name", "year").show(30, truncate=False)

# Step 2: Get weekly maximum temperatures for those hottest months
print("\n[6/7] Calculating weekly maximum temperatures for hottest months...")
weekly_max_temps = weather_clean.join(
    hottest_months.select("city_name", "year", "month"),
    ["city_name", "year", "month"],
    "inner"
).groupBy("city_name", "year", "month", "week") \
.agg(
    max("temperature_2m_max").alias("weekly_max_temperature"),
    avg("temperature_2m_max").alias("weekly_avg_max_temperature"),
    min("temperature_2m_max").alias("weekly_min_temperature"),
    count("*").alias("days_in_week")
).orderBy("city_name", "year", "month", "week")

# Show results
print("\n[7/7] Results - Weekly Maximum Temperatures for Hottest Months:")
print("=" * 80)
weekly_max_temps.show(100, truncate=False)

# Summary: Overall hottest months across all years
print("\nOverall hottest month for each district (across all years):")
print("=" * 80)

overall_hottest = monthly_avg_temps.groupBy("city_name", "month") \
    .agg(
        round(avg("avg_max_temp"), 2).alias("overall_avg_max_temp")
    )

window_spec_overall = Window.partitionBy("city_name").orderBy(desc("overall_avg_max_temp"))

overall_hottest_month = overall_hottest.withColumn(
    "rank",
    row_number().over(window_spec_overall)
).filter(col("rank") == 1)

# Add month names
month_names_udf = udf(lambda m: ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
                                  "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][m], StringType())

overall_hottest_month = overall_hottest_month.withColumn(
    "month_name",
    month_names_udf(col("month"))
).select("city_name", "month_name", "overall_avg_max_temp") \
 .orderBy(desc("overall_avg_max_temp"))

overall_hottest_month.show(30, truncate=False)

# Save results
output_path = "/weather/results/weekly_max_temps_hottest_months"
print(f"\nSaving results to: {output_path}")

weekly_max_temps.write.mode("overwrite") \
    .option("header", "true") \
    .csv(output_path)

weekly_max_temps.write.mode("overwrite") \
    .parquet(output_path + "_parquet")

# Also save the hottest months summary
hottest_months.write.mode("overwrite") \
    .option("header", "true") \
    .csv("/weather/results/hottest_months_summary")

print("\n✓ Analysis complete!")
print(f"✓ Results saved to: {output_path}")
print("=" * 80)

# Additional analysis: Temperature patterns in hottest months
print("\nTemperature patterns in hottest months:")
print("-" * 80)

temp_variation = weekly_max_temps.groupBy("city_name") \
    .agg(
        round(avg("weekly_max_temperature"), 2).alias("avg_weekly_max"),
        round(max("weekly_max_temperature"), 2).alias("highest_weekly_max"),
        round(min("weekly_max_temperature"), 2).alias("lowest_weekly_max"),
        round(stddev("weekly_max_temperature"), 2).alias("temperature_std_dev")
    ).orderBy(desc("highest_weekly_max"))

temp_variation.show(30, truncate=False)

spark.stop()