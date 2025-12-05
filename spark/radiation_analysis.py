from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Solar Radiation Analysis") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

print("=" * 80)
print("TASK 2.3.1: Solar Radiation Analysis")
print("=" * 80)

# Load location data
print("\n[1/6] Loading location data...")
location_df = spark.read.option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/weather/raw/location/locationData.csv")

print(f"Loaded {location_df.count()} locations")
location_df.show(5)

# Load weather data
print("\n[2/6] Loading weather data...")
weather_df = spark.read.option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/weather/raw/weather/weatherData.csv")

print(f"Loaded {weather_df.count()} weather records")

# Parse date column and extract year, month
print("\n[3/6] Parsing dates and extracting time components...")
weather_df = weather_df.withColumn(
    "parsed_date",
    to_date(col("date"), "M/d/yyyy")
).filter(
    col("parsed_date").isNotNull()
)

weather_df = weather_df.withColumn("year", year(col("parsed_date"))) \
                       .withColumn("month", month(col("parsed_date")))

# Join with location data
print("\n[4/6] Joining weather data with location data...")
weather_with_location = weather_df.join(
    location_df.select("location_id", "city_name"),
    "location_id",
    "left"
)

# Filter valid radiation data
weather_clean = weather_with_location.filter(
    (col("shortwave_radiation_sum").isNotNull()) &
    (col("shortwave_radiation_sum") >= 0) &
    (col("shortwave_radiation_sum") < 50)  # Sanity check
)

print(f"Clean records after filtering: {weather_clean.count()}")

# Calculate percentage of days with radiation > 15 MJ/m² per district per month
print("\n[5/6] Calculating radiation analysis...")
radiation_analysis = weather_clean.groupBy("city_name", "year", "month") \
    .agg(
        count(when(col("shortwave_radiation_sum") > 15, True)).alias("high_radiation_days"),
        count("*").alias("total_days"),
        avg("shortwave_radiation_sum").alias("avg_radiation"),
        max("shortwave_radiation_sum").alias("max_radiation")
    ).withColumn(
        "percentage_high_radiation",
        round((col("high_radiation_days") / col("total_days")) * 100, 2)
    ).orderBy("city_name", "year", "month")

# Show results
print("\n[6/6] Results:")
print("=" * 80)
radiation_analysis.show(50, truncate=False)

# Summary statistics by district
print("\nSummary by District (All Years):")
print("=" * 80)
district_summary = radiation_analysis.groupBy("city_name") \
    .agg(
        round(avg("percentage_high_radiation"), 2).alias("avg_percentage_high_radiation"),
        round(avg("avg_radiation"), 2).alias("overall_avg_radiation"),
        round(max("max_radiation"), 2).alias("highest_radiation_recorded")
    ).orderBy(desc("avg_percentage_high_radiation"))

district_summary.show(30, truncate=False)

# Save results
output_path = "/weather/results/radiation_analysis"
print(f"\nSaving results to: {output_path}")

radiation_analysis.write.mode("overwrite") \
    .option("header", "true") \
    .csv(output_path)

# Also save as Parquet for better performance
radiation_analysis.write.mode("overwrite") \
    .parquet(output_path + "_parquet")

print("\n✓ Analysis complete!")
print(f"✓ Results saved to: {output_path}")
print("=" * 80)

# Additional insights
print("\nAdditional Insights:")
print("-" * 80)

# Top 5 districts with highest percentage of high radiation days
print("\nTop 5 districts with most high-radiation days:")
top_districts = district_summary.limit(5)
top_districts.show(truncate=False)

# Months with highest radiation across all districts
print("\nAverage high-radiation percentage by month (all districts, all years):")
monthly_pattern = radiation_analysis.groupBy("month") \
    .agg(
        round(avg("percentage_high_radiation"), 2).alias("avg_percentage"),
        round(avg("avg_radiation"), 2).alias("avg_radiation_value")
    ).orderBy("month")

# Add month names
month_names = ["", "January", "February", "March", "April", "May", "June",
               "July", "August", "September", "October", "November", "December"]

monthly_pattern_named = monthly_pattern.rdd.map(
    lambda row: (month_names[row.month], row.avg_percentage, row.avg_radiation_value)
).toDF(["month_name", "avg_percentage_high_radiation", "avg_radiation"])

monthly_pattern_named.show(12, truncate=False)

spark.stop()