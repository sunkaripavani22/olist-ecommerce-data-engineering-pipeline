# Databricks notebook source
tables = [
    "bronze_customers",
    "bronze_orders",
    "bronze_order_items",
    "silver_customers",
    "silver_orders",
    "silver_order_items",
    "incremental_orders",
    "gold_sales_kpis",
    "gold_state_sales",
    "gold_product_performance",
    "gold_customer_performance",
    "gold_monthly_sales",
    "data_quality_results"
]

for table_name in tables:
    df = spark.table(f"workspace.ecommerce.{table_name}")

    print(
        table_name,
        "->",
        df.count(),
        "records"
    )

# COMMAND ----------

display(
    spark.table("workspace.ecommerce.gold_sales_kpis")
)

# COMMAND ----------

silver_orders = spark.table(
    "workspace.ecommerce.silver_orders"
)

silver_order_items = spark.table(
    "workspace.ecommerce.silver_order_items"
)

print(
    "Total orders:",
    silver_orders.select("order_id").distinct().count()
)

print(
    "Orders with items:",
    silver_order_items.select("order_id").distinct().count()
)

print(
    "Orders without items:",
    silver_orders.join(
        silver_order_items.select("order_id").distinct(),
        on="order_id",
        how="left_anti"
    ).count()
)