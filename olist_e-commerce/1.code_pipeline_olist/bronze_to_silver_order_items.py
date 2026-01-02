# Databricks notebook source
# MAGIC %pip install databricks-labs-dqx==0.10.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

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
from pyspark.sql.types import *
import os

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.rule import DQRowRule, DQForEachColRule, DQDatasetRule
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiler.profiler import DQProfiler
from pyspark.sql import DataFrame


# COMMAND ----------

# Define variables

bronze_table = f"{BRONZE}.order_items"
input_table_name = f"{BRONZE}.order_items"
valid_output_table_name = f"{SILVER}.order_items"
invalid_output_table_name = f"{SILVER}.order_items_reject"

checkpoint_path = "/Volumes/olist/silver/checkpoints/order_items"
schema_path = "/Volumes/olist/silver/checkpoints/order_items_schema"

# COMMAND ----------

# # checkpoints_path = '/Volumes/default/silver/checkpoints/silver_sales/'
# dbutils.fs.rm(os.path.join(checkpoint_path), recurse=True)
# dbutils.fs.rm(os.path.join(schema_path), recurse=True)


# COMMAND ----------

# %sql
# drop table if exists silver.order_items;
# drop table if exists silver.order_items_reject

# COMMAND ----------

# Ensures that the folder folders exists in DBFS (Databricks File System)
dbutils.fs.mkdirs(checkpoint_path)
dbutils.fs.mkdirs(schema_path)

# COMMAND ----------

df = spark.read.table(bronze_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Define primary key

# COMMAND ----------

# display(df)

# COMMAND ----------

# check unique key
df.count() == df.select('order_id','product_id','order_item_id').distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC => Combination of 'order_id','product_id','order_item_id' will be primary key of this table.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Check Data Quality

# COMMAND ----------

# MAGIC %md
# MAGIC 2.1. Define Quality rules

# COMMAND ----------

source_checks = [
    # Check not null
    DQRowRule(
        name='order_id_is_not_null'
        ,check_func=check_funcs.is_not_null
        ,criticality='error' # 'error' or 'warn'
        ,column='order_id' # 1 cot vi la rule cac dong trong 1 cot
    ),
    DQRowRule(
    name='product_id_is_not_null'
    ,check_func=check_funcs.is_not_null
    ,criticality='error' # 'error' or 'warn'
    ,column='product_id' # 1 cot vi la rule cac dong trong 1 cot
    ),
    DQRowRule(
    name='order_item_id_is_not_null'
    ,check_func=check_funcs.is_not_null
    ,criticality='error' # 'error' or 'warn'
    ,column='order_item_id' # 1 cot vi la rule cac dong trong 1 cot
    ),

    # Check unique
    DQDatasetRule(
        name='CustomerKey_is_unique'
        ,check_func=check_funcs.is_unique
        ,criticality='error' # 'error' or 'warn'
        ,columns=['order_id','product_id','order_item_id'] # nhieu cot vi la rule cua cac dong trong full dataset
    )

]

# COMMAND ----------

# MAGIC %md
# MAGIC 2.2. Apply Quality rules

# COMMAND ----------

ws = WorkspaceClient()

# COMMAND ----------

dq_engine = DQEngine(ws)
valid_df, invalid_df = dq_engine.apply_checks_and_split(df, source_checks)

# COMMAND ----------

valid_df.count()

# COMMAND ----------

invalid_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Stream to Silver layer

# COMMAND ----------

# MAGIC %md
# MAGIC - Check Data Quality rules
# MAGIC - Stream to Silver layer

# COMMAND ----------

def transform_batch(batch_df: DataFrame, batch_id: int):

    # ----------------------------
    # 1️⃣ NOT NULL check
    # ----------------------------
    null_violation_df = batch_df.filter(
        col("order_id").isNull()
        | col("product_id").isNull()
        | col("order_item_id").isNull()
    )

    not_null_df = batch_df.filter(
        col("order_id").isNotNull()
        & col("product_id").isNotNull()
        & col("order_item_id").isNotNull()
    )

    # ----------------------------
    # 2️⃣ UNIQUE check (composite key)
    # ----------------------------
    dup_keys_df = (
        not_null_df
        .groupBy("order_id", "product_id", "order_item_id")
        .agg(count("*").alias("cnt"))
        .filter(col("cnt") > 1)
        .select("order_id", "product_id", "order_item_id")
    )

    duplicate_violation_df = not_null_df.join(
        dup_keys_df,
        on=["order_id", "product_id", "order_item_id"],
        how="inner"
    )

    # ----------------------------
    # 3️⃣ VALID rows
    # ----------------------------
    valid_df = not_null_df.join(
        dup_keys_df,
        on=["order_id", "product_id", "order_item_id"],
        how="left_anti"
    )

    # ----------------------------
    # 5️⃣ CHANGE DATA TYPE
    # ----------------------------

    valid_df = (
        valid_df
        .withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date")))
        .withColumn("price", col("price").cast('float'))
        .withColumn("freight_value", col("freight_value").cast('float'))
    )

    # ----------------------------
    # 4️⃣ INVALID rows (EXPLICIT)
    # ----------------------------
    invalid_df = null_violation_df.unionByName(duplicate_violation_df)

    # ----------------------------
    # 5️⃣ WRITE VALID → SILVER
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

    # ----------------------------
    # 6️⃣ WRITE INVALID → REJECT
    # ----------------------------
    if invalid_df.count() > 0:   # ✅ SAFE emptiness check
        (
            invalid_df
            .withColumn("dq_batch_id", lit(batch_id))
            .withColumn("dq_processed_at", current_timestamp())
            .write
            .mode("append")
            .saveAsTable(invalid_output_table_name)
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
# MAGIC from silver.order_items