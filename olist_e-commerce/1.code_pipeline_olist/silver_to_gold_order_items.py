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

from pyspark.sql.functions import *
from pyspark.sql import functions as F
from pyspark.sql.types import *
import os

# COMMAND ----------

from databricks.sdk import WorkspaceClient
# from databricks.labs.dqx import check_funcs
# from databricks.labs.dqx.rule import DQRowRule, DQForEachColRule, DQDatasetRule
# from databricks.labs.dqx.engine import DQEngine
# from databricks.labs.dqx.profiler.profiler import DQProfiler
from pyspark.sql import DataFrame


# COMMAND ----------

# Define variables
input_table_name = f"{SILVER}.order_items"
valid_output_table_name = f"{GOLD}.order_items"
invalid_output_table_name = f"{GOLD}.order_items_reject"

checkpoint_path = "/Volumes/olist/gold/checkpoints/order_items"
schema_path = "/Volumes/olist/gold/checkpoints/order_items_schema"

# COMMAND ----------

dbutils.fs.rm(os.path.join(checkpoint_path), recurse=True)
dbutils.fs.rm(os.path.join(schema_path), recurse=True)


# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists gold.order_items;
# MAGIC drop table if exists gold.order_items_reject

# COMMAND ----------

# Ensures that the folder folders exists in DBFS (Databricks File System)
dbutils.fs.mkdirs(checkpoint_path)
dbutils.fs.mkdirs(schema_path)

# COMMAND ----------

df = spark.read.table(input_table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream to gold layer

# COMMAND ----------

# MAGIC %md
# MAGIC - Aggregate data
# MAGIC - Stream to gold layer

# COMMAND ----------

def transform_batch(batch_df: DataFrame, batch_id: int):

    # ----------------------------
    # 1️⃣ GROUP DATA BY PRIMARY KEYS
    # ----------------------------
    valid_df = (
        df.groupBy(
            "order_id",
            "product_id",
            "seller_id",
            "shipping_limit_date"
        )
        .agg(
            F.count("*").alias("quantity"),
            F.avg("price").alias("avg_price"),
            F.avg("freight_value").alias("avg_freight_value")
        )
    )

    # ----------------------------
    # 5️⃣ WRITE VALID → gold
    # ----------------------------
    if valid_df.count() > 0:
        (
            valid_df
            .withColumn("dq_batch_id", lit(batch_id))
            .withColumn("dq_processed_at", current_timestamp())
            .write
            .mode("append")
            .saveAsTable(valid_output_table_name)
        )
    else:
        pass

# COMMAND ----------

query = (
    spark.readStream
    .table(input_table_name)
    .writeStream
    .trigger(availableNow=True)  # or .trigger(processingTime="5 minutes")
    .option("checkpointLocation", checkpoint_path)
    .foreachBatch(transform_batch)
    .start()
)

query.awaitTermination()


# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*)
# MAGIC from gold.order_items