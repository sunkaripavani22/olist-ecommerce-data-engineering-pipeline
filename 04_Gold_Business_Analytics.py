# Databricks notebook source
silver_customers = spark.table(
    "workspace.ecommerce.silver_customers"
)

silver_orders = spark.table(
    "workspace.ecommerce.silver_orders"
)

silver_order_items = spark.table(
    "workspace.ecommerce.silver_order_items"
)

print("Customers:", silver_customers.count())
print("Orders:", silver_orders.count())
print("Order Items:", silver_order_items.count())

# COMMAND ----------

from pyspark.sql.functions import sum as spark_sum

total_sales = silver_order_items.agg(
    spark_sum("price").alias("total_sales")
)

display(total_sales)

# COMMAND ----------

from pyspark.sql.functions import countDistinct

total_orders = silver_orders.agg(
    countDistinct("order_id").alias("total_orders")
)

display(total_orders)

# COMMAND ----------

from pyspark.sql.functions import sum as spark_sum, countDistinct, round

aov = silver_order_items.agg(
    round(
        spark_sum("price") / countDistinct("order_id"),
        2
    ).alias("average_order_value")
)

display(aov)


# COMMAND ----------

total_freight = silver_order_items.agg(
    round(
        spark_sum("freight_value"),
        2
    ).alias("total_freight")
)

display(total_freight)

# COMMAND ----------

from pyspark.sql.functions import (
    sum as spark_sum,
    countDistinct,
    round
)

# COMMAND ----------

gold_sales_kpis = silver_order_items.agg(
    round(spark_sum("price"), 2).alias("total_sales"),

    countDistinct("order_id").alias("total_orders"),

    round(
        spark_sum("price") / countDistinct("order_id"), 2
    ).alias("average_order_value"),

    round(spark_sum("freight_value"), 2).alias("total_freight")
)

display(gold_sales_kpis)

# COMMAND ----------

gold_sales_kpis.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.gold_sales_kpis")

# COMMAND ----------

display(
    spark.table("workspace.ecommerce.gold_sales_kpis")
)

# COMMAND ----------

from pyspark.sql.functions import col

orders_with_state = silver_order_items.join(
    silver_orders.select("order_id", "customer_id"),
    on="order_id",
    how="inner"
).join(
    silver_customers.select("customer_id", "customer_state"),
    on="customer_id",
    how="inner"
)

print("Joined records:", orders_with_state.count())

display(orders_with_state.limit(10))

# COMMAND ----------

from pyspark.sql.functions import sum as spark_sum, round

state_sales = orders_with_state.groupBy(
    "customer_state"
).agg(
    round(spark_sum("price"), 2).alias("total_sales")
).orderBy(
    col("total_sales").desc()
)

display(state_sales)

# COMMAND ----------

state_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.gold_state_sales")

# COMMAND ----------

display(
    spark.table("workspace.ecommerce.gold_state_sales")
)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    avg,
    round
)

# COMMAND ----------

product_performance = silver_order_items.groupBy(
    "product_id"
).agg(
    count("order_id").alias("total_units_sold"),

    round(
        spark_sum("price"), 2
    ).alias("total_revenue"),

    round(
        avg("price"), 2
    ).alias("average_price")

).orderBy(
    col("total_revenue").desc()
)

display(product_performance.limit(10))

# COMMAND ----------

product_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.gold_product_performance")

# COMMAND ----------

display(
    spark.table("workspace.ecommerce.gold_product_performance").limit(10)
)

# COMMAND ----------

silver_customers = spark.table("workspace.ecommerce.silver_customers")
silver_orders = spark.table("workspace.ecommerce.silver_orders")
silver_order_items = spark.table("workspace.ecommerce.silver_order_items")

# COMMAND ----------

customer_purchases = silver_order_items.join(
    silver_orders.select("order_id", "customer_id"),
    on="order_id",
    how="inner"
).join(
    silver_customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state"
    ),
    on="customer_id",
    how="inner"
)

print("Joined records:", customer_purchases.count())

display(customer_purchases.limit(10))

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    countDistinct,
    sum as spark_sum,
    round
)

customer_performance = customer_purchases.groupBy(
    "customer_unique_id"
).agg(
    countDistinct("order_id").alias("total_orders"),

    round(
        spark_sum("price"), 2
    ).alias("total_spent"),

    round(
        spark_sum("price") / countDistinct("order_id"), 2
    ).alias("average_order_value")
).orderBy(
    col("total_spent").desc()
)

display(customer_performance.limit(10))

# COMMAND ----------

customer_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.gold_customer_performance")

# COMMAND ----------

display(
    spark.table("workspace.ecommerce.gold_customer_performance").limit(10)
)

# COMMAND ----------

silver_orders = spark.table("workspace.ecommerce.silver_orders")
silver_order_items = spark.table("workspace.ecommerce.silver_order_items")

# COMMAND ----------

monthly_sales_data = silver_order_items.join(
    silver_orders.select(
        "order_id",
        "order_purchase_timestamp"
    ),
    on="order_id",
    how="inner"
)

print("Joined records:", monthly_sales_data.count())

display(monthly_sales_data.limit(10))

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    date_format,
    sum as spark_sum,
    countDistinct,
    round
)

monthly_sales = monthly_sales_data.withColumn(
    "order_month",
    date_format(col("order_purchase_timestamp"), "yyyy-MM")
)

display(monthly_sales.select(
    "order_id",
    "order_purchase_timestamp",
    "order_month",
    "price"
).limit(10))

# COMMAND ----------

monthly_sales_summary = monthly_sales.groupBy(
    "order_month"
).agg(
    round(spark_sum("price"), 2).alias("total_revenue"),
    countDistinct("order_id").alias("total_orders")
).orderBy(
    col("order_month")
)

display(monthly_sales_summary)

# COMMAND ----------

monthly_sales_summary = monthly_sales.groupBy(
    "order_month"
).agg(
    round(spark_sum("price"), 2).alias("total_revenue"),
    countDistinct("order_id").alias("total_orders")
).orderBy(
    col("order_month")
)

display(monthly_sales_summary)

# COMMAND ----------

monthly_sales_summary = monthly_sales.groupBy(
    "order_month"
).agg(
    round(spark_sum("price"), 2).alias("total_revenue"),
    countDistinct("order_id").alias("total_orders")
).orderBy(
    col("order_month")
)

display(monthly_sales_summary)

# COMMAND ----------

monthly_sales_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce.gold_monthly_sales")

# COMMAND ----------

display(
    spark.table("workspace.ecommerce.gold_monthly_sales")
)