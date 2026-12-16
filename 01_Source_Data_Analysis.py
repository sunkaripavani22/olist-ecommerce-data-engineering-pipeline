# Databricks notebook source
print("Welcome to E-Commerce Data Engineering")

print("Project: End-to-End Data Pipeline")

print("Platform: Databricks")

# COMMAND ----------

spark

# COMMAND ----------

print(spark.version)

# COMMAND ----------


catalogs = spark.sql("SHOW CATALOGS")

display(catalogs)


# COMMAND ----------

customer_path="/Volumes/workspace/ecommerce/ecommerce_raw_data/olist_customers_dataset.csv"
customers_df=spark.read.format('csv')\
                .option("header","true")\
                 .option("inferschema","true")\
                .load(customer_path)
display(customers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Reading the CSV 

# COMMAND ----------


base_path = "/Volumes/workspace/ecommerce/ecommerce_raw_data/"

customers_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(base_path + "olist_customers_dataset.csv")

orders_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(base_path + "olist_orders_dataset.csv")

order_items_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(base_path + "olist_order_items_dataset.csv")


# COMMAND ----------


display(customers_df)
display(orders_df)
display(order_items_df)


# COMMAND ----------

# MAGIC %md
# MAGIC Display Schema

# COMMAND ----------


print("CUSTOMERS SCHEMA")
customers_df.printSchema()

print("ORDERS SCHEMA")
orders_df.printSchema()

print("ORDER ITEMS SCHEMA")
order_items_df.printSchema()


# COMMAND ----------

print("customers",customers_df.count())
print("orders",orders_df.count())
print("order Items",order_items_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Check Duplicates

# COMMAND ----------


print("Duplicate customer IDs:",
      customers_df.count() - customers_df.select("customer_id").distinct().count())

print("Duplicate order IDs:",
      orders_df.count() - orders_df.select("order_id").distinct().count())

print("Duplicate order-item combinations:",
      order_items_df.count() -
      order_items_df.select("order_id", "order_item_id").distinct().count())


# COMMAND ----------

# MAGIC %md
# MAGIC Check Nulls

# COMMAND ----------

from pyspark.sql.functions import col,sum
def check_nulls(df,table_name):
    print(f"Null count:{table_name}")
    result=df.select([sum(col(c).isNull().cast("int")).alias(c)
                      for c in df.columns
                    ])
    display(result)
check_nulls(customers_df, "Customers")
check_nulls(orders_df, "Orders")
check_nulls(order_items_df, "Order Items")

# COMMAND ----------


orders_without_customers = orders_df.join(
    customers_df.select("customer_id"),
    "customer_id",
    "left_anti"
)

items_without_orders = order_items_df.join(
    orders_df.select("order_id"),
    "order_id",
    "left_anti"
)

print("Orders without customers:", orders_without_customers.count())
print("Items without orders:", items_without_orders.count())


# COMMAND ----------

