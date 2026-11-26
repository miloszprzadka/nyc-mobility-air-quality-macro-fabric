# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e94556f4-b2bf-4a56-9c73-f95037f24f8e",
# META       "default_lakehouse_name": "lakehouse_bronze",
# META       "default_lakehouse_workspace_id": "75c1f13b-5e07-4e54-8043-3d1bf514e1cf",
# META       "known_lakehouses": [
# META         {
# META           "id": "e94556f4-b2bf-4a56-9c73-f95037f24f8e"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

files = notebookutils.fs.ls("Files")
print("=== FILES IN BRONZE ===")
for f in files:
    print(f"Name: {f.name} | Path: {f.path} | IsDir: {f.isDir}")

print("\n=== TABLES IN BRONZE ===")
tables = spark.sql("SHOW TABLES").collect()

for t in tables:
    full_table_name = f"{t.namespace}.{t.tableName}" if t.namespace else t.tableName
    df = spark.table(full_table_name)
    print(f"\nTable: {full_table_name} | Row count: {df.count()}")
    df.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_aq = spark.table("dbo.openaq_bronze")
print("=== OPENAQ COVERAGE ===")
df_aq.select(
    F.min("datetime_from_utc").alias("min_date"),
    F.max("datetime_to_utc").alias("max_date"),
    F.countDistinct("location_id").alias("distinct_locations")
).show(truncate=False)

df_aq.groupBy("parameter_name", "units").count().show(truncate=False)

df_taxi = spark.read.option("mergeSchema", "true").parquet("Files/yellow_tripdata_2025-*.parquet")
print(f"=== NYC TAXI 2025 ===\nTotal rows: {df_taxi.count()}")
df_taxi.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
