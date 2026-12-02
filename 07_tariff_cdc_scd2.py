# Databricks notebook source
tariff_path = "abfss://smart-utility@nithinstsmartutility2.dfs.core.windows.net/reference/tariffs/"
tariff_dim_table = "nithins_smart_utility.reference.dim_tariff"

print("Tariff path:", tariff_path)
print("Target table:", tariff_dim_table)

# COMMAND ----------

dbutils.widgets.dropdown("load_type", "initial", ["initial", "incremental"], "Load Type")
load_type = dbutils.widgets.get("load_type")
print("Load type:", load_type)

# COMMAND ----------

from pyspark.sql.functions import current_date, lit

if load_type == "initial":
    table_exists = spark.catalog.tableExists(tariff_dim_table)
    if table_exists:
        raise Exception("dim_tariff already exists — refusing to re-run initial load. Use incremental instead.")

    df_initial = spark.read.json(tariff_path + "tariffs_initial.json")

    df_tariff_dim = (
        df_initial
        .withColumn("start_date", current_date())
        .withColumn("end_date", lit(None).cast("date"))
        .withColumn("is_current", lit(True))
    )

    df_tariff_dim.write.format("delta").mode("overwrite").saveAsTable(tariff_dim_table)
    print("dim_tariff created. Records:", spark.table(tariff_dim_table).count())
else:
    print("Skipping initial — load_type is 'incremental'")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM nithins_smart_utility.reference.dim_tariff ORDER BY tariff_id;

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_date, lit

if load_type == "incremental":
    if not spark.catalog.tableExists(tariff_dim_table):
        raise Exception("dim_tariff doesn't exist — run with load_type=initial first.")

    processed_path = tariff_path + "processed/"

    pending = sorted(
        [f for f in dbutils.fs.ls(tariff_path)
         if f.name.startswith("tariffs_incremental_") and f.name.endswith(".json")],
        key=lambda f: f.name
    )

    if not pending:
        print("No new CDC files to process.")
    else:
        dbutils.fs.mkdirs(processed_path)
        target = DeltaTable.forName(spark, tariff_dim_table)

        for f in pending:
            df_changes = spark.read.json(f.path)
            df_updates = df_changes.filter(col("operation") == "UPDATE")
            df_new_plans = df_changes.filter(col("operation") == "INSERT")

            current = spark.table(tariff_dim_table).filter("is_current = true")

            # only genuine changes create a new version
            df_real_updates = (
                df_updates.alias("s")
                .join(current.alias("c"), "tariff_id")
                .filter(
                    (col("s.rate_per_unit") != col("c.rate_per_unit")) |
                    (col("s.tariff_name") != col("c.tariff_name"))
                )
                .select(
                    "tariff_id",
                    col("s.tariff_name").alias("tariff_name"),
                    col("s.customer_type").alias("customer_type"),
                    col("s.rate_per_unit").alias("rate_per_unit")
                )
            )

            existing_ids = spark.table(tariff_dim_table).select("tariff_id").distinct()
            df_brand_new = (
                df_new_plans.join(existing_ids, "tariff_id", "left_anti")
                .select("tariff_id", "tariff_name", "customer_type", "rate_per_unit")
            )

            # materialise BEFORE touching the table
            real_updates = [r.asDict() for r in df_real_updates.collect()]
            brand_new = [r.asDict() for r in df_brand_new.collect()]

            if real_updates:
                df_ru = spark.createDataFrame(real_updates)
                (
                    target.alias("t")
                    .merge(df_ru.alias("s"), "t.tariff_id = s.tariff_id AND t.is_current = true")
                    .whenMatchedUpdate(set={"end_date": "current_date()", "is_current": "false"})
                    .execute()
                )

            rows_to_add = real_updates + brand_new
            if rows_to_add:
                df_add = (
                    spark.createDataFrame(rows_to_add)
                    .select("tariff_id", "tariff_name", "customer_type", "rate_per_unit")
                    .withColumn("start_date", current_date())
                    .withColumn("end_date", lit(None).cast("date"))
                    .withColumn("is_current", lit(True))
                )
                df_add.write.format("delta").mode("append").saveAsTable(tariff_dim_table)

            dbutils.fs.mv(f.path, processed_path + f.name)
            print(f"Processed {f.name}: {len(real_updates)} new versions, {len(brand_new)} new plans")

        print("Total dim_tariff records:", spark.table(tariff_dim_table).count())
else:
    print("Skipping incremental — load_type is 'initial'")