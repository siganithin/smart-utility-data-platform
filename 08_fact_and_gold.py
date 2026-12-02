# Databricks notebook source
from pyspark.sql.functions import col, when, lit, round, sum, count, avg, max, countDistinct, current_timestamp
from datetime import datetime

silver_table = "nithins_smart_utility.silver.meter_readings_clean"
customer_table = "nithins_smart_utility.reference.dim_customer"
tariff_table = "nithins_smart_utility.reference.dim_tariff"
fact_table = "nithins_smart_utility.gold.fact_meter_readings"
fact_watermark_table = "nithins_smart_utility.gold.fact_watermark"

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {fact_watermark_table} (
    source_table STRING,
    last_processed_ts TIMESTAMP
  )
""")

df_customer = spark.table(customer_table)
df_tariff = spark.table(tariff_table)

watermark_row = (
    spark.table(fact_watermark_table)
    .filter(col("source_table") == "silver_meter_readings")
    .collect()
)
last_watermark = watermark_row[0]["last_processed_ts"] if watermark_row else datetime(1970, 1, 1)
print("Fact watermark (last processed):", last_watermark)

df_silver_new = (
    spark.table(silver_table)
    .filter(col("ingestion_timestamp") > lit(last_watermark))
)

new_count = df_silver_new.count()
print("New silver records to process into fact:", new_count)

# COMMAND ----------

df_fact_base = (
    df_silver_new.alias("m")
    .join(df_customer.alias("c"), col("m.customer_id") == col("c.customer_id"), "left")
    .select(
        col("m.reading_id"), col("m.meter_id"), col("m.customer_id"),
        col("m.timestamp").alias("reading_timestamp"),
        col("m.reading").alias("reading_value"),
        col("m.region"), col("m.reading_date"),
        col("m.anomaly_type"), col("m.anomaly_severity"), col("m.is_anomaly"),
        col("m.consumption_status"), col("m.rolling_avg"), col("m.rolling_stddev"),
        col("c.customer_name"), col("c.customer_type"), col("c.tariff_id")
    )
)

# Real subscription-based join: customer's tariff_id -> dim_tariff, matched on date range
df_fact = (
    df_fact_base.alias("f")
    .join(
        df_tariff.alias("t"),
        (col("f.tariff_id") == col("t.tariff_id")) &
        (col("f.reading_timestamp") >= col("t.start_date")) &
        (col("t.end_date").isNull() | (col("f.reading_timestamp") < col("t.end_date"))),
        "left"
    )
    .select(
        col("f.*"),
        col("t.tariff_name"),
        col("t.rate_per_unit")
    )
    .withColumn("estimated_bill_amount", round(col("reading_value") * col("rate_per_unit"), 2))
)

print("Fact records built this run:", df_fact.count())

# sanity check: how many fact rows failed to match a tariff at all
missing_tariff = df_fact.filter(col("rate_per_unit").isNull()).count()
print("Records with no matching tariff:", missing_tariff)

display(df_fact.limit(10))

# COMMAND ----------

from delta.tables import DeltaTable

fact_exists = spark.catalog.tableExists(fact_table)

if not fact_exists:
    df_fact.write.format("delta").mode("overwrite").saveAsTable(fact_table)
    print("Fact table created with first batch:", df_fact.count(), "rows")
else:
    target = DeltaTable.forName(spark, fact_table)
    (
        target.alias("t")
        .merge(df_fact.alias("s"), "t.reading_id = s.reading_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    print("Merged into fact. Total fact rows now:", spark.table(fact_table).count())

if new_count > 0:
    new_max = df_silver_new.agg({"ingestion_timestamp": "max"}).collect()[0][0]
    spark.sql(f"""
      MERGE INTO {fact_watermark_table} t
      USING (SELECT 'silver_meter_readings' AS source_table, TIMESTAMP('{new_max}') AS last_processed_ts) s
      ON t.source_table = s.source_table
      WHEN MATCHED THEN UPDATE SET last_processed_ts = s.last_processed_ts
      WHEN NOT MATCHED THEN INSERT *
    """)
    print("Fact watermark advanced to:", new_max)

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import col, round as sround, row_number
from pyspark.sql.window import Window

bad = spark.table(fact_table).filter(col("rate_per_unit").isNull())
bad_count = bad.count()
print("Fact rows needing tariff repair:", bad_count)

if bad_count > 0:
    df_cust = spark.table(customer_table).select(
        "customer_id",
        col("customer_name").alias("c_name"),
        col("customer_type").alias("c_type"),
        col("tariff_id").alias("c_tariff")
    )
    df_t = spark.table(tariff_table).select(
        col("tariff_id").alias("t_id"),
        col("tariff_name").alias("t_name"),
        col("rate_per_unit").alias("t_rate"),
        "start_date", "end_date"
    )

    w = Window.partitionBy("reading_id").orderBy(col("start_date").desc())

    repaired = (
        bad.select("reading_id", "reading_value", "reading_timestamp", "customer_id")
        .join(df_cust, "customer_id", "inner")
        .join(
            df_t,
            (col("c_tariff") == col("t_id")) &
            (col("reading_timestamp") >= col("start_date")) &
            (col("end_date").isNull() | (col("reading_timestamp") < col("end_date"))),
            "inner"
        )
        .withColumn("rn", row_number().over(w))
        .filter("rn = 1")
        .select(
            "reading_id",
            col("c_name").alias("customer_name"),
            col("c_type").alias("customer_type"),
            col("c_tariff").alias("tariff_id"),
            col("t_name").alias("tariff_name"),
            col("t_rate").alias("rate_per_unit"),
            sround(col("reading_value") * col("t_rate"), 2).alias("estimated_bill_amount")
        )
    )

    (
        DeltaTable.forName(spark, fact_table).alias("t")
        .merge(repaired.alias("s"), "t.reading_id = s.reading_id")
        .whenMatchedUpdate(set={
            "customer_name": "s.customer_name",
            "customer_type": "s.customer_type",
            "tariff_id": "s.tariff_id",
            "tariff_name": "s.tariff_name",
            "rate_per_unit": "s.rate_per_unit",
            "estimated_bill_amount": "s.estimated_bill_amount"
        })
        .execute()
    )

    remaining = spark.table(fact_table).filter(col("rate_per_unit").isNull()).count()
    print("Rows still without tariff after repair:", remaining)

# COMMAND ----------

df_fact_all = spark.table(fact_table)

gold_anomaly_summary = (
    df_fact_all.groupBy("reading_date", "anomaly_type", "anomaly_severity")
    .agg(count("*").alias("reading_count"), countDistinct("meter_id").alias("affected_meters"),
         round(avg("reading_value"), 2).alias("average_reading"), round(max("reading_value"), 2).alias("maximum_reading"))
)
gold_anomaly_summary.write.format("delta").mode("overwrite").saveAsTable("nithins_smart_utility.gold.gold_anomaly_summary")

gold_regional_trends = (
    df_fact_all.groupBy("reading_date", "region")
    .agg(count("*").alias("total_readings"), countDistinct("meter_id").alias("active_meters"),
         round(avg("reading_value"), 2).alias("average_consumption"),
         round(sum("reading_value"), 2).alias("total_consumption"),
         count(when(col("is_anomaly") == True, 1)).alias("anomaly_count"))
)
gold_regional_trends.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable("nithins_smart_utility.gold.gold_regional_trends")

gold_customer_priority = (
    df_fact_all.groupBy("customer_id", "customer_name", "customer_type", "region")
    .agg(count("*").alias("total_readings"), round(sum("reading_value"), 2).alias("total_consumption"),
         round(avg("reading_value"), 2).alias("average_consumption"),
         count(when(col("is_anomaly") == True, 1)).alias("anomaly_count"),
         round(sum("estimated_bill_amount"), 2).alias("estimated_bill_amount"))
    .withColumn("priority", when(col("anomaly_count") >= 5, "HIGH").when(col("anomaly_count") >= 2, "MEDIUM").otherwise("LOW"))
)
gold_customer_priority.write.format("delta").mode("overwrite").saveAsTable("nithins_smart_utility.gold.gold_customer_priority")

print("Gold summary tables refreshed.")

# COMMAND ----------

from pyspark.sql.functions import rand, round as sround

df_billing_base = (
    df_fact_all.filter(col("customer_id").isNotNull()).filter(col("rate_per_unit").isNotNull())
    .groupBy("customer_id", "reading_date")
    .agg(round(sum("reading_value"), 2).alias("billed_units"),
         round(sum("estimated_bill_amount"), 2).alias("estimated_source_amount"))
)

# independent-looking variance using Spark's built-in rand() instead of a UDF
# rand() gives a uniform [0,1) value per row; scale it to a -5% to +8% range
df_billing_source = (
    df_billing_base
    .filter(col("estimated_source_amount").isNotNull())   # guard against nulls before the math
    .withColumn(
        "actual_bill_amount",
        sround(col("estimated_source_amount") * (lit(1) + (rand() * lit(0.13) - lit(0.05))), 2)
    )
    .select(col("customer_id"), col("reading_date").alias("billing_date"), "billed_units", "actual_bill_amount")
)

billing_json_path = "abfss://smart-utility@nithinstsmartutility2.dfs.core.windows.net/reference/billing/billing_data.json"

import json as jsonlib
json_rows = "\n".join(jsonlib.dumps(row.asDict(recursive=True), default=str) for row in df_billing_source.collect())

dbutils.fs.put(billing_json_path, json_rows, overwrite=True)
print("Billing source written:", df_billing_source.count(), "records")

# COMMAND ----------

df_actual_billing = spark.read.json(billing_json_path)

df_estimated_billing = (
    df_fact_all.filter(col("customer_id").isNotNull()).filter(col("rate_per_unit").isNotNull())
    .groupBy("customer_id", "reading_date")
    .agg(round(sum("reading_value"), 2).alias("estimated_units"),
         round(sum("estimated_bill_amount"), 2).alias("estimated_bill_amount"))
)

from pyspark.sql.functions import abs as sabs

gold_billing_accuracy = (
    df_estimated_billing.alias("e")
    .join(df_actual_billing.alias("a"),
          (col("e.customer_id") == col("a.customer_id")) & (col("e.reading_date") == col("a.billing_date")), "left")
    .select(col("e.customer_id"), col("e.reading_date").alias("billing_date"),
            col("e.estimated_units"), col("e.estimated_bill_amount"),
            col("a.billed_units"), col("a.actual_bill_amount"))
    .withColumn("billing_difference", round(col("actual_bill_amount") - col("estimated_bill_amount"), 2))
    .withColumn(
        "billing_accuracy_percentage",
        round(lit(100) - (sabs(col("billing_difference")) /
              when(col("actual_bill_amount") != 0, col("actual_bill_amount")).otherwise(lit(1))) * 100, 2)
    )
)

gold_billing_accuracy.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable("nithins_smart_utility.gold.gold_billing_accuracy")
print("gold_billing_accuracy refreshed.")
display(gold_billing_accuracy.orderBy("billing_date", "customer_id").limit(20))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.gold.fact_meter_readings;

# COMMAND ----------

# MAGIC %sql
# MAGIC --check 
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.gold.fact_meter_readings WHERE rate_per_unit IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.gold.gold_billing_accuracy;
# MAGIC SELECT AVG(billing_accuracy_percentage) FROM nithins_smart_utility.gold.gold_billing_accuracy;