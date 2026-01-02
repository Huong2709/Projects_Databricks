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
from pyspark.sql.window import Window
from pyspark.sql import functions as F, DataFrame, SparkSession
from delta.tables import DeltaTable

# COMMAND ----------

# Define variables

bronze_table = f"{BRONZE}.products"
input_table_name = f"{BRONZE}.products"
valid_output_table_name = f"{SILVER}.products"
invalid_output_table_name = f"{SILVER}.products_reject"

checkpoint_path = "/Volumes/olist/silver/checkpoints/products"
schema_path = "/Volumes/olist/silver/checkpoints/products_schema"

# COMMAND ----------

# dbutils.fs.rm(os.path.join(checkpoint_path), recurse=True)
# dbutils.fs.rm(os.path.join(schema_path), recurse=True)

# COMMAND ----------

# %sql
# drop table if exists silver.products;
# drop table if exists silver.products_reject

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

df.count()

# COMMAND ----------

# check unique key
df.count() == df.select('product_id','_ingest_time').distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC => Composite 'products_id', '_ingest_time' will be primary key of this table.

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
        name='product_id_is_not_null'
        ,check_func=check_funcs.is_not_null
        ,criticality='error' # 'error' or 'warn'
        ,column='product_id' # 1 cot vi la rule cac dong trong 1 cot
    ),
    DQRowRule(
        name='_ingest_time_is_not_null'
        ,check_func=check_funcs.is_not_null
        ,criticality='error' # 'error' or 'warn'
        ,column='_ingest_time' # 1 cot vi la rule cac dong trong 1 cot
    ),

    # Check unique
    DQDatasetRule(
        name='key_is_unique'
        ,check_func=check_funcs.is_unique
        ,criticality='error' # 'error' or 'warn'
        ,columns=['product_id','_ingest_time'] # nhieu cot vi la rule cua cac dong trong full dataset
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
# MAGIC ### 3. Incremental load to Silver layer

# COMMAND ----------

# MAGIC %md
# MAGIC - Check Data Quality rules
# MAGIC - Stream to Silver layer

# COMMAND ----------

def check_quality(batch_df: DataFrame, batch_id: int):

    # ----------------------------
    # 1️⃣ NOT NULL check
    # ----------------------------
    null_violation_df = batch_df.filter(
        col("product_id").isNull()
        | col("_ingest_time").isNull()
    )

    not_null_df = batch_df.filter(
        col("product_id").isNotNull()
        & col("_ingest_time").isNotNull()
    )

    # ----------------------------
    # 2️⃣ UNIQUE check
    # ----------------------------
    dup_keys_df = (
        not_null_df
        .groupBy("product_id","_ingest_time")
        .agg(count("*").alias("cnt"))
        .filter(col("cnt") > 1)
        .select("product_id","_ingest_time")
    )

    duplicate_violation_df = not_null_df.join(
        dup_keys_df,
        on=["product_id","_ingest_time"],
        how="inner"
    )

    # ----------------------------
    # 3️⃣ VALID rows
    # ----------------------------
    valid_df = not_null_df.join(
        dup_keys_df,
        on=["product_id","_ingest_time"],
        how="left_anti"
    )

    # ----------------------------
    # 4️⃣ INVALID rows (EXPLICIT)
    # ----------------------------
    invalid_df = null_violation_df.unionByName(duplicate_violation_df)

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

    return valid_df

# COMMAND ----------

def translate_product(batch_df: DataFrame, batch_id: int):
    translate_df = (
        spark.read.table("silver.product_category_translation")
        .select(
            "product_category_name",
            F.col("product_category_name_english")
        )
    )

    result_df = (
        batch_df
        .join(
            translate_df,
            on="product_category_name",
            how="left"
        )
    )

    return result_df


# COMMAND ----------

def change_data_type(batch_df:DataFrame, batch_id:int):
    batch_df = (
        batch_df
        .withColumn("product_weight_g", col("product_weight_g").cast("float"))
        .withColumn("product_length_cm", col("product_length_cm").cast("float"))
        .withColumn("product_height_cm", col("product_height_cm").cast("float"))
        .withColumn("product_width_cm", col("product_width_cm").cast("float"))
    )
    return batch_df


# COMMAND ----------

def define_effective(batch_df: DataFrame, batch_id: int):
    w = (
        Window
        .partitionBy("product_id")
        .orderBy("EffectiveFrom")
    )

    batch_df = (
        batch_df
        .withColumn("EffectiveFrom", F.col("_ingest_time"))
        .withColumn(
            "EffectiveTo",
            F.lead("EffectiveFrom").over(w)
        )
        .withColumn(
            "IsActive",
            F.when(F.col("EffectiveTo").isNull(), F.lit(True)).otherwise(F.lit(False))
        )
    )
    return batch_df
    

# COMMAND ----------

def filter_records(batch_df:DataFrame, batch_id:int):
    if batch_df.isEmpty():
        return None

    w = (
        Window
        .partitionBy("product_id")
        .orderBy("EffectiveFrom")
    )

    transformed_df = (
        batch_df
        .withColumn("_incoming_order", F.row_number().over(w))
    )

    # 1️⃣ Row with smallest EffectiveFrom → UPDATE
    df_for_update = (
        transformed_df
        .filter(F.col("_incoming_order") == 1)
        .withColumn("_merge_key", F.col("product_id"))
    )

    # 2️⃣ Remaining rows → INSERT
    df_for_insert = (
        transformed_df
        .filter(F.col("_incoming_order") > 1)
        .withColumn("_merge_key", F.lit(None))
    )

    # 3️⃣ Final staging DataFrame
    final_df = df_for_update.unionByName(df_for_insert)

    return final_df

# COMMAND ----------

def merge_to_target(batch_df:DataFrame, spark_session: SparkSession):

    # 1️⃣ Table does NOT exist → initial load
    if not spark_session.catalog.tableExists(valid_output_table_name):
        (
            batch_df
            .drop("_merge_key")  # optional cleanup
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(valid_output_table_name)
        )
        return


    # 2️⃣ Table exists → MERGE
    list_columns = batch_df.columns
    target_to_source_mapping = {
        f"{column}": f"source.{column}"
        for column in list_columns
        if column != "_merge_key"
    }

    (
        DeltaTable.forName(spark_session, valid_output_table_name)
        .alias("target")
        .merge(
            source=batch_df.alias("source"),
            condition="""
                source._merge_key = target.product_id
                AND target.IsActive = true
            """
        )
        .whenMatchedUpdate(
            set={
                "EffectiveTo": "source.EffectiveFrom",
                "IsActive": "false"
            }
        )
        .whenNotMatchedInsert(
            condition="source._merge_key IS NULL",
            values=target_to_source_mapping
        )
        .execute()
    )


# COMMAND ----------

def transform_batch(batch_df:DataFrame, batch_id:int):
    spark_session = batch_df.sparkSession
    transform_df = check_quality(batch_df,batch_id)
    transform_df = translate_product(transform_df,batch_id)
    transform_df = change_data_type(transform_df,batch_id)
    transform_df = define_effective(transform_df,batch_id)
    final_df = filter_records(transform_df,batch_id)
    merge_to_target(final_df, spark_session)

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
# MAGIC from silver.products

# COMMAND ----------

