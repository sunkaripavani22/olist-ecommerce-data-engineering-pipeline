# Databricks notebook source

bronze_customers = spark.table(
    "workspace.ecommerce.bronze_customers"
)

print("Bronze customer records:", bronze_customers.count())

display(bronze_customers.limit(5))
base_path = "/Volumes/workspace/ecommerce/ecommerce_raw_data/"

print("Base path:", base_path)


# COMMAND ----------


orders_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(base_path + "olist_orders_dataset.csv")


orders_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.bronze_orders")

bronze_orders = spark.table("workspace.ecommerce.bronze_orders")

print("Bronze orders records:", bronze_orders.count())


# COMMAND ----------


order_items_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(base_path + "olist_order_items_dataset.csv")

order_items_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.bronze_order_items")

bronze_order_items = spark.table(
    "workspace.ecommerce.bronze_order_items"
)

print("Bronze order items records:", bronze_order_items.count())


# COMMAND ----------


bronze_customers = spark.table("workspace.ecommerce.bronze_customers")
bronze_orders = spark.table("workspace.ecommerce.bronze_orders")
bronze_order_items = spark.table("workspace.ecommerce.bronze_order_items")

print("Customers:", bronze_customers.count())
print("Orders:", bronze_orders.count())
print("Order Items:", bronze_order_items.count())
