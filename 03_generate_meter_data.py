# Databricks notebook source
# MAGIC %pip install Faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

from faker import Faker
import random, json, uuid
from datetime import datetime, timedelta

fake = Faker()

readings_path = "/Volumes/nithins_smart_utility/bronze/meter_readings_landing/"
meter_dim_table = "nithins_smart_utility.reference.dim_meter"
customer_dim_table = "nithins_smart_utility.reference.dim_customer"

print("Readings path:", readings_path)

# COMMAND ----------

dbutils.fs.put(readings_path + "test_file.json", '{"test": "hello"}', overwrite=True)
display(dbutils.fs.ls(readings_path))

# COMMAND ----------

dbutils.fs.rm(readings_path + "test_file.json")

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.dropdown("mode", "both", ["generate_meters", "generate_readings", "both"], "Mode")
mode = dbutils.widgets.get("mode")
print("Mode:", mode)

# COMMAND ----------



# COMMAND ----------

if mode in ("generate_readings", "both"):
    meters = spark.sql(f"""
        SELECT m.*
        FROM {meter_dim_table} m
        JOIN {customer_dim_table} c ON m.customer_id = c.customer_id
        WHERE m.is_active = true AND c.is_active = true
    """).collect()
    print("Meters with active customers:", len(meters))

    if len(meters) == 0:
        raise Exception("No active meters found — run mode='generate_meters' first.")

    current_time = datetime.now()
    records = []
    for m in meters:
        reading_value = round(random.uniform(2.0, 8.0), 2)
        p = random.random()
        if p < 0.05:
            reading_value = round(random.uniform(25.0, 50.0), 2)
        elif p < 0.08:
            reading_value = 0.0

        ts = current_time
        if random.random() < 0.02:
            ts = current_time - timedelta(minutes=random.randint(5, 30))

        record = {
            "reading_id": str(uuid.uuid4()),
            "meter_id": m["meter_id"],
            "customer_id": m["customer_id"],
            "timestamp": ts.isoformat(),
            "reading": reading_value,
            "region": m["region"]
        }

        dice = random.random()
        if dice < 0.01:
            record["reading"] = None
        elif dice < 0.02:
            record["reading"] = "N/A"

        records.append(record)
        if random.random() < 0.01:
            records.append(dict(record))

    file_name = f"meter_readings_{current_time.strftime('%Y%m%d_%H%M%S')}.json"
    dbutils.fs.put(readings_path + file_name, "\n".join(json.dumps(r) for r in records), overwrite=True)
    print(f"Wrote {len(records)} records to {file_name}")
else:
    print("Skipping reading generation")

# COMMAND ----------

if mode == "generate_readings":
    meter_count = spark.table(meter_dim_table).filter("is_active = true").count()
    print("Active meters found:", meter_count)

    if meter_count == 0:
        raise Exception("No active meters found — run mode='generate_meters' first.")

    meters = spark.table(meter_dim_table).filter("is_active = true").collect()
    current_time = datetime.now()

    records = []
    for m in meters:
        reading_value = round(random.uniform(2.0, 8.0), 2)
        p = random.random()
        if p < 0.05:
            reading_value = round(random.uniform(25.0, 50.0), 2)
        elif p < 0.08:
            reading_value = 0.0

        ts = current_time
        if random.random() < 0.02:
            ts = current_time - timedelta(minutes=random.randint(5, 30))

        record = {
            "reading_id": str(uuid.uuid4()),
            "meter_id": m["meter_id"],
            "customer_id": m["customer_id"],
            "timestamp": ts.isoformat(),
            "reading": reading_value,
            "region": m["region"]
        }

        dice = random.random()
        if dice < 0.01:
            record["reading"] = None
        elif dice < 0.02:
            record["reading"] = "N/A"

        records.append(record)
        if random.random() < 0.01:
            records.append(dict(record))

    print("Records built in memory:", len(records))

    timestamp_for_file = current_time.strftime("%Y%m%d_%H%M%S")
    file_name = f"meter_readings_{timestamp_for_file}.json"
    file_path = readings_path + file_name

    json_content = "\n".join(json.dumps(r) for r in records)
    print("JSON content length (chars):", len(json_content))

    dbutils.fs.put(file_path, json_content, overwrite=True)
    print("File written to:", file_path)

    verify = dbutils.fs.ls(readings_path)
    print("Files now in folder:", [f.name for f in verify])
else:
    print("Skipping — mode is 'generate_meters'")

# COMMAND ----------

display(dbutils.fs.ls(readings_path))