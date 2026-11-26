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
from pyspark.sql.window import Window

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_db = "`Microsoft Fabric Data Engineering Project`.lakehouse_bronze.dbo"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# OPENAQ

df_aq_raw = spark.table(f"{bronze_db}.openaq_bronze")

df_aq_silver = df_aq_raw.filter(
    F.col("value").isNotNull() &
    (F.col("value") >= 0) &
    F.col("location_id").isNotNull() &
    F.col("parameter_name").isNotNull() &
    F.col("datetime_from_utc").isNotNull()
).withColumn(
    "parameter_name", F.lower(F.trim(F.col("parameter_name")))
).withColumn(
    "location_name", F.trim(F.col("location_name"))
).withColumn(
    "datetime_nyc", F.from_utc_timestamp(F.col("datetime_from_utc"), "America/New_York")
).withColumn(
    "measurement_date", F.to_date(F.col("datetime_nyc"))
).withColumn(
    "measurement_year", F.year(F.col("datetime_nyc"))
).withColumn(
    "measurement_month", F.month(F.col("datetime_nyc"))
).withColumn(
    "measurement_hour", F.hour(F.col("datetime_nyc"))
).dropDuplicates([
    "location_id", "sensor_id", "parameter_name", "datetime_from_utc"
]).select(
    "location_id",
    "location_name",
    "latitude",
    "longitude",
    "sensor_id",
    "parameter_name",
    "units",
    F.col("value").cast("double").alias("measurement_value"),
    "datetime_from_utc",
    "datetime_nyc",
    "measurement_date",
    "measurement_year",
    "measurement_month",
    "measurement_hour"
)

df_aq_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.openaq_silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ECB FX

df_fx_raw = spark.table(f"{bronze_db}.ecb_fx_bronze")

df_fx_clean = df_fx_raw.filter(
    F.col("TIME_PERIOD").isNotNull() &
    F.col("OBS_VALUE").isNotNull() &
    (F.col("OBS_VALUE") > 0)
).select(
    F.col("TIME_PERIOD").cast("date").alias("fx_date"),
    F.trim(F.col("CURRENCY")).alias("currency"),
    F.trim(F.col("CURRENCY_DENOM")).alias("currency_denom"),
    F.col("OBS_VALUE").cast("double").alias("usd_per_eur_rate")
).dropDuplicates(["fx_date"])

# Generate continuous calendar to forward-fill weekends and holidays
date_bounds = df_fx_clean.select(F.min("fx_date").alias("min_d"), F.max("fx_date").alias("max_d")).collect()[0]
df_calendar = spark.sql(
    f"SELECT explode(sequence(to_date('{date_bounds['min_d']}'), to_date('{date_bounds['max_d']}'), interval 1 day)) AS fx_date"
)

window_ffill = Window.orderBy("fx_date").rowsBetween(Window.unboundedPreceding, 0)

df_fx_silver = df_calendar.join(df_fx_clean, on="fx_date", how="left") \
    .withColumn("usd_per_eur_rate", F.last("usd_per_eur_rate", ignorenulls=True).over(window_ffill)) \
    .withColumn("currency", F.last("currency", ignorenulls=True).over(window_ffill)) \
    .withColumn("currency_denom", F.last("currency_denom", ignorenulls=True).over(window_ffill)) \
    .withColumn("eur_per_usd_rate", F.round(F.lit(1.0) / F.col("usd_per_eur_rate"), 6)) \
    .withColumn("is_filled_non_business_day", F.col("currency").isNull())

# Re-evaluate is_filled flag cleanly before forward-filling currency
df_fx_silver = df_calendar.join(df_fx_clean, on="fx_date", how="left") \
    .withColumn("is_business_day", F.col("usd_per_eur_rate").isNotNull()) \
    .withColumn("usd_per_eur_rate", F.last("usd_per_eur_rate", ignorenulls=True).over(window_ffill)) \
    .withColumn("currency", F.last("currency", ignorenulls=True).over(window_ffill)) \
    .withColumn("currency_denom", F.last("currency_denom", ignorenulls=True).over(window_ffill)) \
    .withColumn("eur_per_usd_rate", F.round(F.lit(1.0) / F.col("usd_per_eur_rate"), 6))

df_fx_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.ecb_fx_silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# WORLD BANK GDP

df_gdp_raw = spark.table(f"{bronze_db}.worldbank_gdp_bronze")

df_gdp_silver = df_gdp_raw.filter(
    F.col("date").isNotNull() &
    F.col("value").isNotNull() &
    (F.col("value") > 0)
).select(
    F.trim(F.col("countryiso3code")).alias("country_iso3"),
    F.col("date").cast("int").alias("gdp_year"),
    F.col("value").cast("double").alias("gdp_usd")
).dropDuplicates(["country_iso3", "gdp_year"])

df_gdp_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.worldbank_gdp_silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for tbl in ["dbo.openaq_silver", "dbo.ecb_fx_silver", "dbo.worldbank_gdp_silver"]:
    df_t = spark.table(tbl)
    print(f"=== {tbl} | Rows: {df_t.count():,} ===")
    df_t.show(3, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_zones_path = "abfss://75c1f13b-5e07-4e54-8043-3d1bf514e1cf@onelake.dfs.fabric.microsoft.com/e94556f4-b2bf-4a56-9c73-f95037f24f8e/Files/taxi_zone_lookup.csv"

df_zones_raw = spark.read.option("header", "true").option("inferSchema", "true").csv(bronze_zones_path)

df_zones_silver = df_zones_raw.filter(
    F.col("LocationID").isNotNull()
).select(
    F.col("LocationID").cast("int").alias("location_id"),
    F.trim(F.col("Borough")).alias("borough"),
    F.trim(F.col("Zone")).alias("zone"),
    F.trim(F.col("service_zone")).alias("service_zone")
).dropDuplicates(["location_id"])

df_zones_silver.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.taxi_zones_silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_z_check = spark.table("dbo.taxi_zones_silver")
print(f"=== dbo.taxi_zones_silver | Rows: {df_z_check.count():,} ===")
df_z_check.show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
