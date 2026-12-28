# Databricks notebook source
from pyspark.sql import functions as F

catalog = "workspace"
schema = "default"

customers = spark.table(f"{catalog}.{schema}.bronze_customers")
products = spark.table(f"{catalog}.{schema}.bronze_products")
stores = spark.table(f"{catalog}.{schema}.bronze_stores")
dates = spark.table(f"{catalog}.{schema}.bronze_dates")
sales = spark.table(f"{catalog}.{schema}.bronze_sales")

# COMMAND ----------

def standardise_columns(df):
    for old_name in df.columns:
        new_name = (
            old_name.strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
        )
        df = df.withColumnRenamed(old_name, new_name)
    return df

# COMMAND ----------

customers = standardise_columns(customers)
products = standardise_columns(products)
stores = standardise_columns(stores)
dates = standardise_columns(dates)
sales = standardise_columns(sales)

# COMMAND ----------

customers_clean = (
    customers
    .withColumn(
        "customer_name",
        F.initcap(F.concat_ws(" ", F.trim("first_name"), F.trim("last_name")))
    )
    .withColumn("email", F.lower(F.trim(F.col("email"))))
    .withColumn("email_missing", F.col("email").isNull() | (F.col("email") == ""))
    .dropDuplicates(["customer_key"])
)

# COMMAND ----------

products_clean = products.dropDuplicates(["product_key"])

stores_clean = (
    stores
    .withColumn("province", F.initcap(F.trim(F.col("province"))))
    .dropDuplicates(["store_key"])
)

dates_clean = (
    dates
    .withColumn("full_date", F.to_date("full_date"))
    .dropDuplicates(["date_key"])
)

# COMMAND ----------

sales_clean = (
    sales
    .filter(F.col("sale_id").isNotNull())
    .filter(F.col("quantity") > 0)
    .filter(F.col("discount_pct").between(0, 100))
    .dropDuplicates(["sale_id"])
)

print("Sales before:", sales.count(), "after:", sales_clean.count())

# COMMAND ----------

for name, df in {
    "customers": customers_clean,
    "products": products_clean,
    "stores": stores_clean,
    "dates": dates_clean,
    "sales": sales_clean
}.items():
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{catalog}.{schema}.silver_{name}"))
    print(f"Saved silver_{name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.default;