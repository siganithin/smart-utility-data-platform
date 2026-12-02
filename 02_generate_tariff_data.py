# Databricks notebook source
from datetime import datetime
import json, random

tariff_path = "abfss://smart-utility@nithinstsmartutility2.dfs.core.windows.net/reference/tariffs/"
tariff_dim_table = "nithins_smart_utility.reference.dim_tariff"

print("Tariff path:", tariff_path)

# COMMAND ----------

dbutils.widgets.dropdown("load_type", "initial", ["initial", "incremental"], "Load Type")
load_type = dbutils.widgets.get("load_type")
print("Load type:", load_type)

# COMMAND ----------

if load_type == "initial":
    tariffs = [
        {"tariff_id": "T001", "tariff_name": "Residential Basic",   "customer_type": "RESIDENTIAL", "rate_per_unit": 5.50},
        {"tariff_id": "T002", "tariff_name": "Residential Premium", "customer_type": "RESIDENTIAL", "rate_per_unit": 7.50},
        {"tariff_id": "T006", "tariff_name": "Residential Smart",   "customer_type": "RESIDENTIAL", "rate_per_unit": 8.50},
        {"tariff_id": "T003", "tariff_name": "Commercial Basic",    "customer_type": "COMMERCIAL",  "rate_per_unit": 9.00},
        {"tariff_id": "T004", "tariff_name": "Commercial Premium",  "customer_type": "COMMERCIAL",  "rate_per_unit": 12.00},
        {"tariff_id": "T005", "tariff_name": "Industrial",          "customer_type": "COMMERCIAL",  "rate_per_unit": 15.00}
    ]

    json_content = "\n".join(json.dumps(t) for t in tariffs)
    dbutils.fs.put(tariff_path + "tariffs_initial.json", json_content, overwrite=True)
    print(f"Initial tariffs written: {len(tariffs)}")
else:
    print("Skipping initial load — load_type is 'incremental'")

# COMMAND ----------

if load_type == "incremental":
    dim_tariff_exists = spark.catalog.tableExists(tariff_dim_table)
    if not dim_tariff_exists:
        raise Exception("dim_tariff doesn't exist yet — run tariff SCD2 notebook with load_type=initial first.")

    current_tariffs = (
        spark.table(tariff_dim_table)
        .filter("is_current = true")
        .collect()
    )

    rate_changes = []
    for t in random.sample(current_tariffs, min(2, len(current_tariffs))):
        new_rate = round(t["rate_per_unit"] * random.uniform(1.03, 1.08), 2)
        rate_changes.append({
            "tariff_id": t["tariff_id"],
            "tariff_name": t["tariff_name"],
            "customer_type": t["customer_type"],
            "rate_per_unit": new_rate,
            "operation": "UPDATE"
        })

    new_plans = []
    if random.random() < 0.3:
        existing_ids = [t["tariff_id"] for t in current_tariffs]
        next_num = max(int(tid[1:]) for tid in existing_ids) + 1
        ctype = random.choice(["RESIDENTIAL", "COMMERCIAL"])
        new_plans.append({
            "tariff_id": f"T{next_num:03d}",
            "tariff_name": f"{ctype.title()} Special",
            "customer_type": ctype,
            "rate_per_unit": round(random.uniform(6.0, 14.0), 2),
            "operation": "INSERT"
        })

    cdc = rate_changes + new_plans
    if cdc:
        file_name = f"tariffs_incremental_{int(datetime.now().timestamp())}.json"
        json_content = "\n".join(json.dumps(r) for r in cdc)
        dbutils.fs.put(tariff_path + file_name, json_content, overwrite=True)
        print(f"CDC batch written: {file_name}")
        print(f"  Rate changes: {len(rate_changes)}  New plans: {len(new_plans)}")
    else:
        print("No changes generated this run.")
else:
    print("Skipping incremental — load_type is 'initial'")

# COMMAND ----------

