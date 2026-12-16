# Databricks notebook source
from pyspark.sql.functions import col
from delta.tables import DeltaTable

# COMMAND ----------

bronze_orders = spark.table(
    "workspace.ecommerce.bronze_orders"
)

print("Bronze orders count:", bronze_orders.count())

# COMMAND ----------

if not spark.catalog.tableExists(
    "workspace.ecommerce.incremental_orders"
):
    bronze_orders.limit(0).write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable("workspace.ecommerce.incremental_orders")

    print("Incremental target table created.")
else:
    print("Incremental target table already exists.")

# COMMAND ----------

existing_orders = spark.table(
    "workspace.ecommerce.incremental_orders"
)

new_records = bronze_orders.join(
    existing_orders.select("order_id"),
    on="order_id",
    how="left_anti"
)

print("New records to load:", new_records.count())

# COMMAND ----------

target_table = DeltaTable.forName(
    spark,
    "workspace.ecommerce.incremental_orders"
)

target_table.alias("target").merge(
    new_records.alias("source"),
    "target.order_id = source.order_id"
).whenNotMatchedInsertAll().execute()

print("Incremental loading completed.")

# COMMAND ----------

incremental_orders = spark.table(
    "workspace.ecommerce.incremental_orders"
)

print("Final target count:", incremental_orders.count())

# COMMAND ----------

duplicate_orders = incremental_orders.groupBy(
    "order_id"
).count().filter(
    col("count") > 1
)

print("Duplicate order IDs:", duplicate_orders.count())

# COMMAND ----------

display(
    incremental_orders.orderBy("order_purchase_timestamp", ascending=False).limit(10)
)

# COMMAND ----------

print("========== INCREMENTAL LOADING SUMMARY ==========")

print("Bronze records:", bronze_orders.count())
print("Incremental target records:", incremental_orders.count())
print("New records remaining:", new_records.count())
print("Duplicate order IDs:", duplicate_orders.count())

print("==================================================")