from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date
from pyspark.sql.types import FloatType, StringType

# Start Spark Session
spark = SparkSession.builder \
    .appName("Bronze to Silver - Air Quality") \
    .getOrCreate()

print("✅ Spark Session Started")

# Read raw CSV from Bronze layer
print("📂 Reading Bronze layer data...")
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/home/jovyan/data/raw/epa_air_quality.csv")

print(f"✅ Total records loaded: {df.count()}")

# Show sample data
print("📊 Sample data:")
df.show(5)

# Print schema
print("📋 Schema:")
df.printSchema()

# Data Quality Checks
print("🔍 Applying data quality checks...")

# Remove null values
df_clean = df.dropna(subset=[
    "Date Local",
    "Site Num",
    "Parameter Name",
    "Arithmetic Mean"
])

print(f"✅ Records after null removal: {df_clean.count()}")

# Cast columns to correct types
df_clean = df_clean \
    .withColumn("Date Local",
        to_date(col("Date Local"), "yyyy-MM-dd")) \
    .withColumn("Arithmetic Mean",
        col("Arithmetic Mean").cast(FloatType())) \
    .withColumn("AQI",
        col("AQI").cast(FloatType())) \
    .withColumn("Site Num",
        col("Site Num").cast(StringType()))

print("✅ Column types cast successfully")

# Remove duplicates
df_clean = df_clean.dropDuplicates([
    "Site Num",
    "Date Local",
    "Parameter Name"
])

print(f"✅ Records after deduplication: {df_clean.count()}")

# Filter out invalid values
df_clean = df_clean.filter(
    (col("Arithmetic Mean") >= 0) &
    (col("AQI") >= 0)
)

print(f"✅ Records after filtering: {df_clean.count()}")

# Select only needed columns
df_silver = df_clean.select(
    col("Site Num").alias("station_id"),
    col("Date Local").alias("date_local"),
    col("Parameter Name").alias("parameter"),
    col("Arithmetic Mean").alias("avg_value"),
    col("AQI").alias("aqi_value")
)

print("✅ Silver layer columns selected")

# Write to Silver layer as Parquet
print("💾 Writing to Silver layer...")
df_silver.write \
    .mode("overwrite") \
    .parquet("/home/jovyan/data/silver/air_quality_silver")

print(f"✅ Silver layer written successfully")
print(f"✅ Total silver records: {df_silver.count()}")

# Show sample silver data
print("📊 Sample silver data:")
df_silver.show(5)

# Stop Spark Session
spark.stop()
print("✅ Bronze to Silver job completed!")
