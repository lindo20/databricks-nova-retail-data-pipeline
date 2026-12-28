# Databricks notebook source
silver_tables = {
    "customers": spark.table("workspace.default.silver_customers"),
    "products": spark.table("workspace.default.silver_products"),
    "stores": spark.table("workspace.default.silver_stores"),
    "dates": spark.table("workspace.default.silver_dates"),
    "sales": spark.table("workspace.default.silver_sales")
}

for name, df in silver_tables.items():
    print(f"\n========== {name.upper()} ==========")
    print(df.columns)
    df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

customers = spark.table("workspace.default.silver_customers")
products = spark.table("workspace.default.silver_products")
stores = spark.table("workspace.default.silver_stores")
dates = spark.table("workspace.default.silver_dates")
sales = spark.table("workspace.default.silver_sales")

# COMMAND ----------

gold_sales_summary = sales.agg(
    F.countDistinct("sale_id").alias("total_transactions"),
    F.sum("quantity").alias("total_units_sold"),
    F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    F.round(F.avg("total_amount"), 2).alias("average_transaction_value"),
    F.round(F.avg("discount_pct"), 2).alias("average_discount_pct")
)

# COMMAND ----------

gold_sales_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.gold_sales_summary")

# COMMAND ----------

display(gold_sales_summary)

# COMMAND ----------

gold_monthly_sales = (
    sales
    .join(dates, on="date_key", how="left")
    .groupBy("year", "month_number", "month_name")
    .agg(
        F.countDistinct("sale_id").alias("total_transactions"),
        F.sum("quantity").alias("total_units_sold"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue")
    )
    .orderBy("year", "month_number")
)

# COMMAND ----------

gold_monthly_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_monthly_sales")

# COMMAND ----------

gold_product_performance = (
    sales
    .join(products, on="product_key", how="left")
    .groupBy(
        "product_key",
        "product_code",
        "product_name",
        "category",
        "subcategory",
        "brand"
    )
    .agg(
        F.sum("quantity").alias("total_units_sold"),
        F.countDistinct("sale_id").alias("total_transactions"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("discount_pct"), 2).alias("average_discount_pct")
    )
    .orderBy(F.desc("total_revenue"))
)

# COMMAND ----------

gold_product_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_product_performance")

# COMMAND ----------

gold_store_performance = (
    sales
    .join(stores, on="store_key", how="left")
    .groupBy(
        "store_key",
        "store_code",
        "store_name",
        "province",
        "city",
        "store_type"
    )
    .agg(
        F.countDistinct("sale_id").alias("total_transactions"),
        F.sum("quantity").alias("total_units_sold"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("average_transaction_value")
    )
    .orderBy(F.desc("total_revenue"))
)

# COMMAND ----------

gold_store_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_store_performance")

# COMMAND ----------

gold_province_performance = (
    sales
    .join(stores, on="store_key", how="left")
    .groupBy("province")
    .agg(
        F.countDistinct("sale_id").alias("total_transactions"),
        F.sum("quantity").alias("total_units_sold"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("average_transaction_value")
    )
    .orderBy(F.desc("total_revenue"))
)

# COMMAND ----------

gold_province_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_province_performance")

# COMMAND ----------

gold_customer_performance = (
    sales
    .join(customers, on="customer_key", how="left")
    .groupBy(
        "customer_key",
        "customer_code",
        "customer_name",
        "age_group",
        "gender",
        "loyalty_tier"
    )
    .agg(
        F.countDistinct("sale_id").alias("total_transactions"),
        F.sum("quantity").alias("total_units_purchased"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("average_spend")
    )
)

gold_customer_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_customer_performance")

# COMMAND ----------

gold_loyalty_analysis = (
    sales
    .join(customers, on="customer_key", how="left")
    .groupBy("loyalty_tier")
    .agg(
        F.countDistinct("customer_key").alias("total_customers"),
        F.countDistinct("sale_id").alias("total_transactions"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("average_transaction_value")
    )
    .orderBy(F.desc("total_revenue"))
)

gold_loyalty_analysis.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_loyalty_analysis")

# COMMAND ----------

gold_category_analysis = (
    sales
    .join(products, on="product_key", how="left")
    .groupBy("category")
    .agg(
        F.sum("quantity").alias("total_units_sold"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(
            F.sum(F.col("quantity") * F.col("unit_cost")), 2
        ).alias("estimated_product_cost")
    )
    .withColumn(
        "estimated_gross_profit",
        F.round(
            F.col("total_revenue") - F.col("estimated_product_cost"), 2
        )
    )
    .orderBy(F.desc("estimated_gross_profit"))
)

gold_category_analysis.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_category_analysis")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.default;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_sales_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_monthly_sales
# MAGIC ORDER BY year, month_number;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     product_name,
# MAGIC     category,
# MAGIC     total_units_sold,
# MAGIC     total_revenue
# MAGIC FROM workspace.default.gold_product_performance
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_loyalty_analysis
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.gold_province_performance
# MAGIC ORDER BY total_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.default;