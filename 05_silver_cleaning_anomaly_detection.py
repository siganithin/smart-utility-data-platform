# Databricks notebook source
from pyspark.sql.functions import col, count, when, lit, current_timestamp
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, avg, stddev, to_date, year, month, dayofmonth, hour, minute

bronze_table = "nithins_smart_utility.bronze.meter_readings"
silver_table = "nithins_smart_utility.silver.meter_readings_clean"
watermark_table = "nithins_smart_utility.silver.silver_watermark"

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {watermark_table} (
    source_table STRING,
    last_processed_ts TIMESTAMP
  )
""")

print("Bronze:", bronze_table)
print("Silver:", silver_table)
print("Watermark:", watermark_table)

# COMMAND ----------

watermark_row = (
    spark.table(watermark_table)
    .filter(col("source_table") == "meter_readings")
    .collect()
)

from datetime import datetime
last_watermark = watermark_row[0]["last_processed_ts"] if watermark_row else datetime(1970, 1, 1)

print("Watermark (last processed):", last_watermark)

df_bronze_new = (
    spark.table(bronze_table)
    .filter(col("ingestion_timestamp") > lit(last_watermark))
)

new_count = df_bronze_new.count()
print("New bronze records this run:", new_count)

# COMMAND ----------

quality_check = df_bronze_new.select(
    count("*").alias("total_rows"),
    count(when(col("meter_id").isNull(), 1)).alias("null_meter_id"),
    count(when(col("reading").isNull(), 1)).alias("null_reading"),
    count(when(col("reading") == "N/A", 1)).alias("malformed_reading")
)
display(quality_check)

# COMMAND ----------

from pyspark.sql.functions import col

df_typed = (
    df_bronze_new
    .withColumn("reading_numeric", col("reading").try_cast("double"))
    # reading_numeric is null when original was null OR malformed ("N/A" -> null on cast)
)

rows_before = df_typed.count()

df_silver_clean = (
    df_typed
    .filter(col("meter_id").isNotNull())
    .filter(col("customer_id").isNotNull())
    .filter(col("timestamp").isNotNull())
    .filter(col("reading_numeric").isNotNull())     # drops both null and "N/A" rows
    .filter(col("reading_numeric") >= 0)
    .filter(col("region").isNotNull())
    .select(
        "reading_id", "meter_id", "customer_id", "timestamp",
        col("reading_numeric").alias("reading"),
        "region", "file_path", "ingestion_timestamp"
    )
)

rows_after = df_silver_clean.count()
print(f"Rows before cleaning: {rows_before}")
print(f"Rows after cleaning (dropped {rows_before - rows_after} bad rows): {rows_after}")

# COMMAND ----------

df_silver = (
    df_silver_clean
    .withColumn(
        "anomaly_type",
        when(col("reading") == 0, "SUDDEN_ZERO")
        .when(col("reading") >= 25, "HIGH_SPIKE")
        .otherwise("NORMAL")
    )
    .withColumn("is_anomaly", col("anomaly_type") != "NORMAL")
)

meter_window = Window.partitionBy("meter_id").orderBy("timestamp").rowsBetween(-5, -1)

df_silver = (
    df_silver
    .withColumn("rolling_avg", avg("reading").over(meter_window))
    .withColumn("rolling_stddev", stddev("reading").over(meter_window))
)

df_silver = (
    df_silver
    .withColumn(
        "anomaly_type",
        when(col("reading") == 0, "SUDDEN_ZERO")
        .when(col("reading") >= 25, "HIGH_SPIKE")
        .when(
            (col("rolling_avg").isNotNull()) & (col("rolling_stddev").isNotNull()) &
            (
                (col("reading") > col("rolling_avg") + 2 * col("rolling_stddev")) |
                (col("reading") < col("rolling_avg") - 2 * col("rolling_stddev"))
            ),
            "ROLLING_BASELINE_ANOMALY"
        )
        .otherwise("NORMAL")
    )
    .withColumn("is_anomaly", col("anomaly_type") != "NORMAL")
)

display(df_silver.groupBy("anomaly_type").count().orderBy("anomaly_type"))

# COMMAND ----------

dedup_window = Window.partitionBy("reading_id").orderBy(col("ingestion_timestamp").desc())

df_silver = (
    df_silver
    .withColumn("row_num", row_number().over(dedup_window))
    .filter(col("row_num") == 1)
    .drop("row_num")
)

df_silver = (
    df_silver
    .withColumn("reading_date", to_date("timestamp"))
    .withColumn("reading_year", year("timestamp"))
    .withColumn("reading_month", month("timestamp"))
    .withColumn("reading_day", dayofmonth("timestamp"))
    .withColumn("reading_hour", hour("timestamp"))
    .withColumn("reading_minute", minute("timestamp"))
    .withColumn(
        "consumption_status",
        when(col("reading") == 0, "NO_CONSUMPTION")
        .when(col("reading") < 2, "LOW")
        .when(col("reading") <= 8, "NORMAL")
        .when(col("reading") < 25, "HIGH")
        .otherwise("VERY_HIGH")
    )
    .withColumn(
        "anomaly_severity",
        when(col("anomaly_type") == "SUDDEN_ZERO", "MEDIUM")
        .when(col("anomaly_type") == "HIGH_SPIKE", "HIGH")
        .when(col("anomaly_type") == "ROLLING_BASELINE_ANOMALY", "MEDIUM")
        .otherwise("NONE")
    )
)

silver_final = df_silver.select(
    "reading_id", "meter_id", "customer_id", "timestamp", "reading", "region",
    "reading_date", "reading_year", "reading_month", "reading_day", "reading_hour", "reading_minute",
    "rolling_avg", "rolling_stddev", "anomaly_type", "anomaly_severity", "is_anomaly",
    "consumption_status", "file_path", "ingestion_timestamp"
)

print("Final cleaned records this run:", silver_final.count())

# COMMAND ----------

from delta.tables import DeltaTable

silver_exists = spark.catalog.tableExists(silver_table)

if not silver_exists:
    silver_final.write.format("delta").mode("overwrite").saveAsTable(silver_table)
    print("Silver table created with first batch:", silver_final.count(), "rows")
else:
    target = DeltaTable.forName(spark, silver_table)
    (
        target.alias("t")
        .merge(silver_final.alias("s"), "t.reading_id = s.reading_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    print("Merged into silver. Total silver rows now:", spark.table(silver_table).count())

# advance the watermark to the max ingestion_timestamp we just processed
if new_count > 0:
    new_max = df_bronze_new.agg({"ingestion_timestamp": "max"}).collect()[0][0]
    spark.sql(f"""
      MERGE INTO {watermark_table} t
      USING (SELECT 'meter_readings' AS source_table, TIMESTAMP('{new_max}') AS last_processed_ts) s
      ON t.source_table = s.source_table
      WHEN MATCHED THEN UPDATE SET last_processed_ts = s.last_processed_ts
      WHEN NOT MATCHED THEN INSERT *
    """)
    print("Watermark advanced to:", new_max)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.silver.meter_readings_clean;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.silver.meter_readings_clean;
# MAGIC
# MAGIC SELECT * FROM nithins_smart_utility.silver.silver_watermark;