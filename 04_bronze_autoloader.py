# Databricks notebook source
source_path = "/Volumes/nithins_smart_utility/bronze/meter_readings_landing/"

checkpoint_path = (
    "abfss://smart-utility@"
    "nithinstsmartutility2.dfs.core.windows.net/"
    "checkpoints/meter-bronze/"
)

schema_path = (
    "abfss://smart-utility@"
    "nithinstsmartutility2.dfs.core.windows.net/"
    "checkpoints/meter-bronze/schema/"
)

print("Source:", source_path)
print("Checkpoint:", checkpoint_path)
print("Schema:", schema_path)

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)

meter_schema = StructType([
    StructField("reading_id", StringType(), True),
    StructField("meter_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("reading", StringType(), True),   # kept as string — cast happens in silver
    StructField("region", StringType(), True)
])

print(meter_schema)

# COMMAND ----------

df_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .schema(meter_schema)
    .load(source_path)
)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

bronze_df = (
    df_stream
    .select("*", "_metadata.file_path")
    .withColumn("ingestion_timestamp", current_timestamp())
)

# COMMAND ----------

query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable("nithins_smart_utility.bronze.meter_readings")
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.bronze.meter_readings;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT reading_id, meter_id, reading, timestamp
# MAGIC FROM nithins_smart_utility.bronze.meter_readings
# MAGIC WHERE reading IS NULL OR reading = 'N/A'
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC -------------------------
# MAGIC

# COMMAND ----------

df_check = spark.read.json(source_path)
print("Rows in source JSON:", df_check.count())
display(df_check.limit(5))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT reading_id, meter_id, reading, timestamp
# MAGIC FROM nithins_smart_utility.bronze.meter_readings
# MAGIC WHERE reading IS NULL OR reading = 'N/A'
# MAGIC LIMIT 20;
# MAGIC