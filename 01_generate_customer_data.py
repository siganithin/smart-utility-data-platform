# Databricks notebook source
# MAGIC %pip install Faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

from faker import Faker
import random, json, uuid
from datetime import datetime

fake = Faker()

customer_path = "abfss://smart-utility@nithinstsmartutility2.dfs.core.windows.net/reference/customers/"
customer_dim_table = "nithins_smart_utility.reference.dim_customer"

regions = ["Hyderabad", "Bengaluru", "Chennai", "Mumbai", "Pune"]
customer_types = ["RESIDENTIAL", "COMMERCIAL"]
tariff_by_type = {
    "RESIDENTIAL": ["T001", "T002", "T006"],
    "COMMERCIAL": ["T003", "T004", "T005"]
}

print("Customer path:", customer_path)

# COMMAND ----------

dbutils.widgets.dropdown("load_type", "initial", ["initial", "incremental"], "Load Type")
load_type = dbutils.widgets.get("load_type")
print("Load type:", load_type)

# COMMAND ----------

if load_type == "initial":
    NUM_CUSTOMERS = 2000

    customers = []
    for i in range(1, NUM_CUSTOMERS + 1):
        ctype = random.choice(customer_types)
        customers.append({
            "customer_id": f"C{i:06d}",
            "customer_name": fake.name(),
            "phone": fake.phone_number(),
            "address": fake.address().replace("\n", ", "),
            "region": random.choice(regions),
            "customer_type": ctype,
            "tariff_id": random.choice(tariff_by_type[ctype]),
            "is_active": True
        })

    json_content = "\n".join(json.dumps(c) for c in customers)
    dbutils.fs.put(customer_path + "customers_initial.json", json_content, overwrite=True)
    print(f"Initial customers written: {len(customers)}")
else:
    print("Skipping initial load — load_type is 'incremental'")

# COMMAND ----------

if load_type == "incremental":
    existing = spark.table(customer_dim_table).filter("is_active = true").collect()
    max_id = max(int(c["customer_id"][1:]) for c in existing)

    # new customers
    inserts = []
    for i in range(max_id + 1, max_id + 21):
        ctype = random.choice(customer_types)
        inserts.append({
            "customer_id": f"C{i:06d}", "customer_name": fake.name(),
            "phone": fake.phone_number(), "address": fake.address().replace("\n", ", "),
            "region": random.choice(regions), "customer_type": ctype,
            "tariff_id": random.choice(tariff_by_type[ctype]), "operation": "INSERT"
        })

    # updates (some genuine detail changes, some plan switches)
    updates = []
    for c in random.sample(existing, 15):
        ctype = c["customer_type"]
        updates.append({
            "customer_id": c["customer_id"], "customer_name": c["customer_name"],
            "phone": fake.phone_number(),  # simulate a phone number update
            "address": c["address"], "region": c["region"],
            "customer_type": ctype, "tariff_id": random.choice(tariff_by_type[ctype]),
            "operation": "UPDATE"
        })

    # deletes (churned customers)
    deletes = []
    for c in random.sample(existing, 3):
        deletes.append({
            "customer_id": c["customer_id"], "customer_name": None, "phone": None,
            "address": None, "region": None, "customer_type": None, "tariff_id": None,
            "operation": "DELETE"
        })

    cdc = inserts + updates + deletes
    file_name = f"customers_incremental_{int(datetime.now().timestamp())}.json"
    json_content = "\n".join(json.dumps(r) for r in cdc)
    dbutils.fs.put(customer_path + file_name, json_content, overwrite=True)

    print(f"CDC batch written: {file_name}")
    print(f"  Inserts: {len(inserts)}  Updates: {len(updates)}  Deletes: {len(deletes)}")
else:
    print("Skipping incremental — load_type is 'initial'")

# COMMAND ----------

