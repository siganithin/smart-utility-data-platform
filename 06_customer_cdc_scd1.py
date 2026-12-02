# Databricks notebook source
customer_path = "abfss://smart-utility@nithinstsmartutility2.dfs.core.windows.net/reference/customers/"
customer_dim_table = "nithins_smart_utility.reference.dim_customer"

dbutils.widgets.dropdown("load_type", "initial", ["initial", "incremental"], "Load Type")
load_type = dbutils.widgets.get("load_type")
print("Load type:", load_type)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

if load_type == "initial":
    table_exists = spark.catalog.tableExists(customer_dim_table)
    if table_exists:
        raise Exception("dim_customer already exists — refusing to re-run initial load. Use incremental instead.")

    df_initial = spark.read.json(customer_path + "customers_initial.json")

    df_customer_dim = (
        df_initial
        .withColumn("is_active", lit(True))
        .withColumn("created_at", current_timestamp())
        .withColumn("updated_at", current_timestamp())
    )

    df_customer_dim.write.format("delta").mode("overwrite").saveAsTable(customer_dim_table)
    print("dim_customer created. Records:", spark.table(customer_dim_table).count())
else:
    print("Skipping initial — load_type is 'incremental'")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM nithins_smart_utility.reference.dim_customer;

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import col, when, row_number
from pyspark.sql.window import Window

if load_type == "incremental":
    if not spark.catalog.tableExists(customer_dim_table):
        raise Exception("dim_customer doesn't exist — run with load_type=initial first.")

    processed_path = customer_path + "processed/"

    pending = sorted(
        [f for f in dbutils.fs.ls(customer_path)
         if f.name.startswith("customers_incremental_") and f.name.endswith(".json")],
        key=lambda f: f.name
    )

    if not pending:
        print("No new CDC files to process.")
    else:
        dbutils.fs.mkdirs(processed_path)
        target = DeltaTable.forName(spark, customer_dim_table)

        for f in pending:
            df_changes = spark.read.json(f.path)

            # one row per customer per file; DELETE wins over UPDATE
            w = Window.partitionBy("customer_id").orderBy(
                when(col("operation") == "DELETE", 0).otherwise(1)
            )
            df_changes = df_changes.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")
            n = df_changes.count()

            (
                target.alias("t")
                .merge(df_changes.alias("s"), "t.customer_id = s.customer_id")
                .whenMatchedUpdate(
                    condition="s.operation = 'UPDATE'",
                    set={
                        "customer_name": "s.customer_name", "phone": "s.phone",
                        "address": "s.address", "region": "s.region",
                        "customer_type": "s.customer_type", "tariff_id": "s.tariff_id",
                        "updated_at": "current_timestamp()"
                    }
                )
                .whenMatchedUpdate(
                    condition="s.operation = 'DELETE'",
                    set={"is_active": "false", "updated_at": "current_timestamp()"}
                )
                .whenNotMatchedInsert(
                    condition="s.operation = 'INSERT'",
                    values={
                        "customer_id": "s.customer_id", "customer_name": "s.customer_name",
                        "phone": "s.phone", "address": "s.address", "region": "s.region",
                        "customer_type": "s.customer_type", "tariff_id": "s.tariff_id",
                        "is_active": "true",
                        "created_at": "current_timestamp()", "updated_at": "current_timestamp()"
                    }
                )
                .execute()
            )

            dbutils.fs.mv(f.path, processed_path + f.name)
            print(f"Processed {f.name}: {n} changes, moved to processed/")

        print("Total dim_customer records:", spark.table(customer_dim_table).count())
else:
    print("Skipping incremental — load_type is 'initial'")