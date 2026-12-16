# Databricks notebook source

bronze_customers = spark.table(
    "workspace.ecommerce.bronze_customers"
)

display(bronze_customers.limit(5))

print("Bronze customer records:", bronze_customers.count())


# COMMAND ----------

# MAGIC %md
# MAGIC COUNT NULLS

# COMMAND ----------

from pyspark.sql.functions import col, sum

null_counts = bronze_customers.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in bronze_customers.columns
])

display(null_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC COUNT DUPLICATES

# COMMAND ----------

print("Total records:", bronze_customers.count())

print(
    "Duplicate customer IDs:",
    bronze_customers.count()
    - bronze_customers.select("customer_id").distinct().count()
)

# COMMAND ----------

silver_customers = bronze_customers \
    .filter(
        col("customer_id").isNotNull() &
        col("customer_unique_id").isNotNull()
    ) \
    .dropDuplicates(["customer_id"])

# COMMAND ----------

print("Bronze records:", bronze_customers.count())
print("Silver records:", silver_customers.count())

display(silver_customers.limit(10))

# COMMAND ----------

silver_customers.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.silver_customers")

# COMMAND ----------

bronze_orders = spark.table(
    "workspace.ecommerce.bronze_orders"
)

print("Bronze Orders:", bronze_orders.count())

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum

bronze_orders.select([
    spark_sum(col(c).isNull().cast("int")).alias(c)
    for c in bronze_orders.columns
]).show(truncate=False)

# COMMAND ----------

silver_orders = bronze_orders.filter(
    col("order_id").isNotNull() &
    col("customer_id").isNotNull()
).dropDuplicates(["order_id"])

# COMMAND ----------

print("Bronze Orders:", bronze_orders.count())
print("Silver Orders:", silver_orders.count())

display(silver_orders.limit(10))

# COMMAND ----------

silver_orders.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.silver_orders")

# COMMAND ----------

bronze_order_items = spark.table(
    "workspace.ecommerce.bronze_order_items"
)

print("Bronze Order Items:", bronze_order_items.count())

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum

null_counts = bronze_order_items.select([
    spark_sum(col(c).isNull().cast("int")).alias(c)
    for c in bronze_order_items.columns
])

null_counts.show(truncate=False)

# COMMAND ----------

bronze_order_items.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

silver_order_items = bronze_order_items.filter(
    col("order_id").isNotNull() &
    col("order_item_id").isNotNull() &
    col("product_id").isNotNull() &
    col("seller_id").isNotNull()
).dropDuplicates(["order_id", "order_item_id"])

# COMMAND ----------

print("Bronze Order Items:", bronze_order_items.count())
print("Silver Order Items:", silver_order_items.count())

display(silver_order_items.limit(10))

# COMMAND ----------

silver_order_items.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.silver_order_items")