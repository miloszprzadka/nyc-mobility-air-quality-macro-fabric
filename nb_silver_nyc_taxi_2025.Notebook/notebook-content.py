# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ae6b5ed1-9eaf-4945-bc4e-0e9c2f288759",
# META       "default_lakehouse_name": "lakehouse_silver",
# META       "default_lakehouse_workspace_id": "75c1f13b-5e07-4e54-8043-3d1bf514e1cf",
# META       "known_lakehouses": [
# META         {
# META           "id": "ae6b5ed1-9eaf-4945-bc4e-0e9c2f288759"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_taxi_path = "abfss://75c1f13b-5e07-4e54-8043-3d1bf514e1cf@onelake.dfs.fabric.microsoft.com/e94556f4-b2bf-4a56-9c73-f95037f24f8e/Files/yellow_tripdata_2025-*.parquet"

df_raw = spark.read.option("mergeSchema", "true").parquet(bronze_taxi_path)
raw_count = df_raw.count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_standardized = df_raw.select(
    F.col("VendorID").alias("vendor_id"),
    F.col("tpep_pickup_datetime").alias("pickup_datetime"),
    F.col("tpep_dropoff_datetime").alias("dropoff_datetime"),
    F.coalesce(F.col("passenger_count"), F.lit(1)).cast("int").alias("passenger_count"),
    F.col("trip_distance").cast("double").alias("trip_distance"),
    F.col("RatecodeID").cast("int").alias("ratecode_id"),
    F.col("store_and_fwd_flag").alias("store_and_fwd_flag"),
    F.col("PULocationID").cast("int").alias("pu_location_id"),
    F.col("DOLocationID").cast("int").alias("do_location_id"),
    F.col("payment_type").cast("int").alias("payment_type"),
    F.col("fare_amount").cast("double").alias("fare_amount"),
    F.col("extra").cast("double").alias("extra"),
    F.col("mta_tax").cast("double").alias("mta_tax"),
    F.col("tip_amount").cast("double").alias("tip_amount"),
    F.col("tolls_amount").cast("double").alias("tolls_amount"),
    F.col("improvement_surcharge").cast("double").alias("improvement_surcharge"),
    F.col("total_amount").cast("double").alias("total_amount"),
    F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
    F.col("Airport_fee").cast("double").alias("airport_fee"),
    F.col("cbd_congestion_fee").cast("double").alias("cbd_congestion_fee")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_cleaned = df_standardized.filter(
    (F.col("pickup_datetime") >= F.lit("2025-01-01 00:00:00")) &
    (F.col("pickup_datetime") < F.lit("2026-01-01 00:00:00")) &
    (F.col("dropoff_datetime") >= F.col("pickup_datetime")) &
    (F.col("trip_distance") > 0) &
    (F.col("trip_distance") < 500) &
    (F.col("fare_amount") >= 0) &
    (F.col("total_amount") > 0) &
    (F.col("pu_location_id").isNotNull()) &
    (F.col("do_location_id").isNotNull())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_deduped = df_cleaned.dropDuplicates([
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "pu_location_id",
    "do_location_id",
    "total_amount"
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver = df_deduped.withColumn("pickup_date", F.to_date("pickup_datetime")) \
    .withColumn("pickup_year", F.year("pickup_datetime")) \
    .withColumn("pickup_month", F.month("pickup_datetime")) \
    .withColumn("pickup_hour", F.hour("pickup_datetime")) \
    .withColumn(
        "trip_duration_minutes",
        F.round((F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60.0, 2)
    ) \
    .filter((F.col("trip_duration_minutes") > 0) & (F.col("trip_duration_minutes") <= 720))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.nyc_taxi_silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_check = spark.table("dbo.nyc_taxi_silver")
silver_count = df_check.count()

print(f"Raw rows: {raw_count:,}")
print(f"Silver rows: {silver_count:,}")
print(f"Filtered/deduped rows: {raw_count - silver_count:,} ({((raw_count - silver_count) / raw_count) * 100:.2f}%)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_check.select(
    F.min("pickup_date").alias("min_date"),
    F.max("pickup_date").alias("max_date"),
    F.round(F.avg("total_amount"), 2).alias("avg_total_usd"),
    F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_min")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
