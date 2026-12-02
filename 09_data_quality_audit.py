# Databricks notebook source
from pyspark.sql.functions import col, count, when, current_timestamp, lit, countDistinct
from datetime import datetime
import uuid

silver_table = "nithins_smart_utility.silver.meter_readings_clean"
customer_table = "nithins_smart_utility.reference.dim_customer"
tariff_table = "nithins_smart_utility.reference.dim_tariff"
meter_table = "nithins_smart_utility.reference.dim_meter"
fact_table = "nithins_smart_utility.gold.fact_meter_readings"
billing_table = "nithins_smart_utility.gold.gold_billing_accuracy"
audit_table = "nithins_smart_utility.gold.pipeline_audit"

df_silver = spark.table(silver_table)
df_customer = spark.table(customer_table)
df_tariff = spark.table(tariff_table)
df_meter = spark.table(meter_table)
df_fact = spark.table(fact_table)
df_billing = spark.table(billing_table)

run_id = str(uuid.uuid4())
print("Run ID:", run_id)

print("Silver:", df_silver.count())
print("Customer:", df_customer.count())
print("Tariff:", df_tariff.count())
print("Meter:", df_meter.count())
print("Fact:", df_fact.count())
print("Billing:", df_billing.count())

# COMMAND ----------

bronze_table = "nithins_smart_utility.bronze.meter_readings"
df_bronze = spark.table(bronze_table)

bronze_total = df_bronze.count()
silver_total = df_silver.count()
dropped = bronze_total - silver_total

null_or_malformed = (
    df_bronze
    .filter(col("reading").isNull() | (col("reading") == "N/A"))
    .count()
)

print("Bronze total:", bronze_total)
print("Silver total:", silver_total)
print("Rows dropped during cleaning:", dropped)
print("  of which null/malformed reading:", null_or_malformed)

# COMMAND ----------

duplicate_readings = (
    df_silver.groupBy("reading_id").count().filter(col("count") > 1)
)
print("Duplicate reading_id groups in silver:", duplicate_readings.count())

# COMMAND ----------

customer_quality = df_customer.select(
    count("*").alias("total_customers"),
    countDistinct("customer_id").alias("unique_customer_ids"),
    count(when(col("customer_id").isNull(), 1)).alias("null_customer_ids"),
    count(when(col("is_active") == False, 1)).alias("inactive_customers")
)
display(customer_quality)

tariff_quality = df_tariff.select(
    count("*").alias("total_tariff_records"),
    countDistinct("tariff_id").alias("unique_tariff_ids")
)
display(tariff_quality)

multiple_current_tariffs = (
    df_tariff.filter(col("is_current") == True).groupBy("tariff_id").count().filter(col("count") > 1)
)
print("Tariffs with multiple current versions (should be 0):", multiple_current_tariffs.count())

meter_quality = df_meter.select(
    count("*").alias("total_meters"),
    countDistinct("meter_id").alias("unique_meter_ids")
)
display(meter_quality)

# COMMAND ----------

missing_tariff = df_fact.filter(col("rate_per_unit").isNull()).count()
print("Fact records without a matched tariff (should be 0):", missing_tariff)

missing_customer = df_fact.filter(col("customer_name").isNull()).count()
print("Fact records without a matched customer:", missing_customer)

# COMMAND ----------

billing_records = df_billing.count()
missing_estimated = df_billing.filter(col("estimated_bill_amount").isNull()).count()
missing_actual = df_billing.filter(col("actual_bill_amount").isNull()).count()

print("Billing records:", billing_records)
print("Missing estimated bills:", missing_estimated)
print("Missing actual bills:", missing_actual)

# COMMAND ----------

quality_passed = (
    silver_total > 0
    and df_fact.count() > 0
    and duplicate_readings.count() == 0
    and multiple_current_tariffs.count() == 0
    and missing_tariff == 0
    and billing_records > 0
    and missing_estimated == 0
    and missing_actual == 0
)

overall_status = "PASS" if quality_passed else "FAIL"

print("================================")
print("PIPELINE DATA QUALITY RESULT:", overall_status)
print("================================")

audit_records = [
    {"run_id": run_id, "table_name": silver_table, "record_count": silver_total,
     "rows_dropped_cleaning": dropped, "status": "PASS" if duplicate_readings.count() == 0 else "FAIL",
     "audit_timestamp": datetime.now()},
    {"run_id": run_id, "table_name": customer_table, "record_count": df_customer.count(),
     "rows_dropped_cleaning": 0, "status": "PASS", "audit_timestamp": datetime.now()},
    {"run_id": run_id, "table_name": tariff_table, "record_count": df_tariff.count(),
     "rows_dropped_cleaning": 0, "status": "PASS" if multiple_current_tariffs.count() == 0 else "FAIL",
     "audit_timestamp": datetime.now()},
    {"run_id": run_id, "table_name": fact_table, "record_count": df_fact.count(),
     "rows_dropped_cleaning": 0, "status": "PASS" if missing_tariff == 0 else "FAIL",
     "audit_timestamp": datetime.now()},
    {"run_id": run_id, "table_name": billing_table, "record_count": billing_records,
     "rows_dropped_cleaning": 0, "status": "PASS" if (missing_estimated == 0 and missing_actual == 0) else "FAIL",
     "audit_timestamp": datetime.now()}
]

df_audit = spark.createDataFrame(audit_records)
display(df_audit)

# COMMAND ----------

table_exists = spark.catalog.tableExists(audit_table)
(
    df_audit.write.format("delta")
    .mode("append" if table_exists else "overwrite")
    .saveAsTable(audit_table)
)

print("Audit saved.")
display(spark.table(audit_table).orderBy(col("audit_timestamp").desc()).limit(20))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN customer_name IS NULL THEN '1) customer not found at load time'
# MAGIC     WHEN tariff_id IS NULL THEN '2) customer has no tariff_id'
# MAGIC     ELSE '3) tariff_id present but no tariff version matches the date'
# MAGIC   END AS reason,
# MAGIC   COUNT(*) AS bad_rows,
# MAGIC   MIN(reading_timestamp) AS earliest,
# MAGIC   MAX(reading_timestamp) AS latest
# MAGIC FROM nithins_smart_utility.gold.fact_meter_readings
# MAGIC WHERE rate_per_unit IS NULL
# MAGIC GROUP BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT tariff_id, rate_per_unit, start_date, end_date, is_current
# MAGIC FROM nithins_smart_utility.reference.dim_tariff
# MAGIC ORDER BY tariff_id, start_date;