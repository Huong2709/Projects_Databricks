# Databricks notebook source
# Set catalog & schema
CATALOG = "olist"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"
BUSINESS = f"{CATALOG}.business"
QUARANTINE = f"{CATALOG}.quarantine"

spark.sql(f"USE CATALOG {CATALOG}")


# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------


order_events_df = spark.table("gold.order_events")

date_bounds = (
    order_events_df
    .select(F.to_date("timestamp").alias("dt"))
    .filter("dt is not null")
    .agg(
        F.min("dt").alias("start_date"),
        F.max("dt").alias("end_date")
    )
    .collect()[0]
)

start_date = date_bounds["start_date"]
end_date = date_bounds["end_date"]


# COMMAND ----------

date_df = spark.sql(
    f"""
    SELECT explode(
        sequence(
            to_date('{start_date}'),
            to_date('{end_date}'),
            interval 1 day
        )
    ) AS key_date
    """
)


# COMMAND ----------

dim_date_df = (
    date_df
    .withColumn("year", F.year("key_date"))
    .withColumn("month", F.month("key_date"))
    .withColumn("month_name", F.date_format("key_date", "MMMM"))
    .withColumn("month_abbr", F.date_format("key_date", "MMM"))
    .withColumn("start_of_month", F.trunc("key_date", "MM"))
    .withColumn("end_of_month", F.last_day("key_date"))
    .withColumn(
        "year_month",
        F.concat_ws(
            "_",
            F.col("year"),
            F.lpad(F.col("month").cast("string"), 2, "0")
        )
    )
)


# COMMAND ----------

(
    dim_date_df
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_date")
)


# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from gold.dim_date
# MAGIC limit 10

# COMMAND ----------

