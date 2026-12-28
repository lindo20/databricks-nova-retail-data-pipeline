# Databricks notebook source
# MAGIC %md 01_bronze_ingestion
# MAGIC

# COMMAND ----------

raw_path = "/Volumes/end_to_end_sales_data_engineering_pipeline/default/raw_data"

files = {
    "bronze_customers": "dim_customer.csv",
    "bronze_products": "dim_product.csv",
    "bronze_stores": "dim_store.csv",
    "bronze_dates": "dim_date.csv",
    "bronze_sales": "fact_sales.csv"
}

for table, filename in files.items():

    df = spark.read.csv(
        f"{raw_path}/{filename}",
        header=True,
        inferSchema=True
    )

    df.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"workspace.default.{table}")

    print(f"Successfully created: {table}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.default;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from bronze_customers;

# COMMAND ----------

tables = {
    "customers": "workspace.default.bronze_customers",
    "products": "workspace.default.bronze_products",
    "stores": "workspace.default.bronze_stores",
    "dates": "workspace.default.bronze_dates",
    "sales": "workspace.default.bronze_sales"
}

dfs = {
    name: spark.table(table_name)
    for name, table_name in tables.items()
}

print("All five Bronze tables loaded successfully!")

# COMMAND ----------

from pyspark.sql.functions import col, sum, when

for name, df in dfs.items():

    print(f"\n========== {name.upper()} NULL CHECK ==========")

    null_counts = df.select([
        sum(
            when(
                col(c).isNull() | (col(c).cast("string") == ""),
                1
            ).otherwise(0)
        ).alias(c)
        for c in df.columns
    ])

    display(null_counts)

# COMMAND ----------

dates_df = dfs["dates"]

print(dates_df.columns)


from pyspark.sql.functions import min, max

display(
    dates_df.select(
        min("full_date").alias("earliest_date"),
        max("full_date").alias("latest_date")
    )
)

# COMMAND ----------

stores_df = dfs["stores"]

print(stores_df.columns)

# COMMAND ----------

display(
    stores_df
    .select("province")
    .distinct()
    .orderBy("province")
)