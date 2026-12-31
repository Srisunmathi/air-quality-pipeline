from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, max, min, count
)
from pyspark.sql.window import Window

# Start Spark Session
spark = SparkSession.builder \
    .appName("Silver to Gold - Air Quality") \
    .getOrCreate()

print("✅ Spark Session Started")

# Read Silver layer data
print("📂 Reading Silver layer data...")
df_silver = spark.read \
    .parquet("/home/jovyan/data/silver/air_quality_silver")

print(f"✅ Total silver records: {df_silver.count()}")

# Show sample data
print("📊 Sample silver data:")
df_silver.show(5)

# Print schema
print("📋 Schema:")
df_silver.printSchema()

# Calculate station level aggregations
print("🔢 Calculating aggregations...")
df_agg = df_silver.groupBy(
    "station_id",
    "date_local",
    "parameter"
).agg(
    avg("avg_value").alias("avg_value"),
    max("avg_value").alias("max_value"),
    min("avg_value").alias("min_value"),
    avg("aqi_value").alias("aqi_value"),
    count("*").alias("record_count")
)

print(f"✅ Aggregations calculated")
print(f"✅ Total aggregated records: {df_agg.count()}")

# Show sample aggregated data
print("📊 Sample aggregated data:")
df_agg.show(5)

# Calculate rolling averages
print("📈 Calculating rolling averages...")

# Window for rolling averages
window_7day = Window \
    .partitionBy("station_id", "parameter") \
    .orderBy("date_local") \
    .rowsBetween(-6, 0)

window_30day = Window \
    .partitionBy("station_id", "parameter") \
    .orderBy("date_local") \
    .rowsBetween(-29, 0)

# Add rolling averages
df_gold = df_agg \
    .withColumn("rolling_7day_avg",
        avg("avg_value").over(window_7day)) \
    .withColumn("rolling_30day_avg",
        avg("avg_value").over(window_30day))

print("✅ Rolling averages calculated")
print(f"✅ Total gold records: {df_gold.count()}")

# Show sample gold data
print("📊 Sample gold data:")
df_gold.show(5)

# Select final gold columns
df_gold_final = df_gold.select(
    col("station_id"),
    col("date_local"),
    col("parameter"),
    col("avg_value"),
    col("max_value"),
    col("min_value"),
    col("aqi_value"),
    col("rolling_7day_avg"),
    col("rolling_30day_avg")
)

print("✅ Gold layer columns selected")

# Write to Gold layer as Parquet
print("💾 Writing to Gold layer...")
df_gold_final.write \
    .mode("overwrite") \
    .parquet("/home/jovyan/data/gold/air_quality_gold")

print(f"✅ Gold layer written successfully")
print(f"✅ Total gold records: {df_gold_final.count()}")

# Show final sample
print("📊 Sample gold data:")
df_gold_final.show(5)

# Stop Spark Session
spark.stop()
print("✅ Silver to Gold job completed!")
