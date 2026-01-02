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

bronze_table = f"{BRONZE}.geolocation"
input_table_name = f"{BRONZE}.geolocation"
valid_output_table_name = f"{SILVER}.geolocation"
invalid_output_table_name = f"{SILVER}.geolocation_reject"

checkpoint_path = "/Volumes/olist/silver/checkpoints/geolocation"
schema_path = "/Volumes/olist/silver/checkpoints/geolocation_schema"

# COMMAND ----------

# dbutils.fs.rm(os.path.join(checkpoint_path), recurse=True)
# dbutils.fs.rm(os.path.join(schema_path), recurse=True)

# COMMAND ----------

# %sql
# drop table if exists silver.geolocation;
# drop table if exists silver.geolocation_reject

# COMMAND ----------

# Ensures that the folder folders exists in DBFS (Databricks File System)
dbutils.fs.mkdirs(checkpoint_path)
dbutils.fs.mkdirs(schema_path)

# COMMAND ----------

df = spark.read.table(bronze_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Profile bronze data & Define primary key

# COMMAND ----------

# ws = WorkspaceClient()
# profiler = DQProfiler(ws)

# COMMAND ----------

# summary_stats, profiles = profiler.profile(df)

# COMMAND ----------

# profiles

# COMMAND ----------

# display(df)

# COMMAND ----------

df.count()

# COMMAND ----------

df = (
    df
    .withColumn(
        "geolocation_city_norm",
        F.lower(
            F.trim(
                F.regexp_replace(
                    F.translate(
                        F.col("geolocation_city"),
                        "áàãâäéèêëíìîïóòõôöúùûüç",
                        "aaaaaeeeeiiiiooooouuuuc"
                    ),
                    r"\s+",
                    " "
                )
            )
        )
    )
)

# COMMAND ----------

df = df.dropDuplicates()

# COMMAND ----------

# df_group = (
#     df.groupBy(
#         "geolocation_zip_code_prefix",
#         "geolocation_lat",
#         "geolocation_lng"
#     )
#     .count()
#     .filter(F.col("count") > 1)
# )

# df_dup = (
#     df.alias("d")
#     .join(
#         df_group.alias("g"),
#         on=[
#             F.col("d.geolocation_zip_code_prefix") == F.col("g.geolocation_zip_code_prefix"),
#             F.col("d.geolocation_lat") == F.col("g.geolocation_lat"),
#             F.col("d.geolocation_lng") == F.col("g.geolocation_lng")
#         ],
#         how="inner"
#     ).orderBy(F.col("d.geolocation_zip_code_prefix"))
# )

# df_dup.display()


# COMMAND ----------

# check unique key
df.count() == df.select('geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state','_ingest_time').distinct().count()

# COMMAND ----------

# MAGIC %md
# MAGIC => Chua xac dinh duoc primary key cua bang nay.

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
        name='zip_code_prefix_is_not_null'
        ,check_func=check_funcs.is_not_null
        ,criticality='error' # 'error' or 'warn'
        ,column='geolocation_zip_code_prefix' # 1 cot vi la rule cac dong trong 1 cot
    ),
    DQRowRule(
        name='geolocation_state_is_not_null'
        ,check_func=check_funcs.is_not_null
        ,criticality='error' # 'error' or 'warn'
        ,column='geolocation_state' # 1 cot vi la rule cac dong trong 1 cot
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
        ,columns=['geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state','_ingest_time'] # nhieu cot vi la rule cua cac dong trong full dataset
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

def norm_city(batch_df: DataFrame, batch_id: int):
    batch_df = (
        batch_df
        .withColumn(
            "geolocation_city_norm",
            F.lower(
                F.trim(
                    F.regexp_replace(
                        F.translate(
                            F.col("geolocation_city"),
                            "áàãâäéèêëíìîïóòõôöúùûüç",
                            "aaaaaeeeeiiiiooooouuuuc"
                        ),
                        r"\s+",
                        " "
                    )
                )
            )
        )
    )
    batch_df = batch_df.dropDuplicates()
    return batch_df

# COMMAND ----------

def check_quality(batch_df: DataFrame, batch_id: int):

    # ----------------------------
    # 1️⃣ NOT NULL check
    # ----------------------------
    null_violation_df = batch_df.filter(
        col("geolocation_zip_code_prefix").isNull()
        | col("geolocation_lat").isNull()
        | col("geolocation_lng").isNull()
        | col("_ingest_time").isNull()
    )

    not_null_df = batch_df.filter(
        col("geolocation_zip_code_prefix").isNotNull()
        & col("geolocation_lat").isNotNull()
        & col("geolocation_lng").isNotNull()
        & col("_ingest_time").isNotNull()
    )

    # ----------------------------
    # 2️⃣ UNIQUE check
    # ----------------------------
    dup_keys_df = (
        not_null_df
        .groupBy('geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state',"_ingest_time")
        .agg(count("*").alias("cnt"))
        .filter(col("cnt") > 1)
        .select('geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state',"_ingest_time")
    )

    duplicate_violation_df = not_null_df.join(
        dup_keys_df,
        on=['geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state',"_ingest_time"],
        how="inner"
    )

    # ----------------------------
    # 3️⃣ VALID rows
    # ----------------------------
    valid_df = not_null_df.join(
        dup_keys_df,
        on=['geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state',"_ingest_time"],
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

def change_data_type(batch_df:DataFrame, batch_id:int):
    batch_df = (
        batch_df
        .withColumn("geolocation_lat", col("geolocation_lat").cast("float"))
        .withColumn("geolocation_lng", col("geolocation_lng").cast("float"))
    )
    return batch_df

# COMMAND ----------

def define_effective(batch_df: DataFrame, batch_id: int):
    w = (
        Window
        .partitionBy('geolocation_zip_code_prefix','geolocation_lat','geolocation_lng','geolocation_city','geolocation_state')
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

def filter_records(batch_df: DataFrame, batch_id: int) -> DataFrame | None:
    if batch_df.isEmpty():
        return None

    w = (
        Window
        .partitionBy(
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state"
        )
        .orderBy("EffectiveFrom")
    )

    transformed_df = (
        batch_df
        .withColumn("_incoming_order", F.row_number().over(w))
    )

    # Earliest EffectiveFrom → UPDATE
    df_for_update = (
        transformed_df
        .filter(F.col("_incoming_order") == 1)
        .withColumn("_merge_key", F.lit(1))
    )

    # Remaining rows → INSERT
    df_for_insert = (
        transformed_df
        .filter(F.col("_incoming_order") > 1)
        .withColumn("_merge_key", F.lit(None))
    )

    # Final staging DataFrame
    final_df = df_for_update.unionByName(df_for_insert)

    return final_df

# COMMAND ----------

def merge_to_target(batch_df: DataFrame, spark: SparkSession) -> None:
    if batch_df is None:
        return

    # Initial load
    if not spark.catalog.tableExists(valid_output_table_name):
        (
            batch_df
            .drop("_merge_key", "_incoming_order")
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(valid_output_table_name)
        )
        return

    insert_columns = [
        c for c in batch_df.columns
        if c not in ("_merge_key", "_incoming_order")
    ]

    insert_mapping = {
        col: f"source.{col}"
        for col in insert_columns
    }

    (
        DeltaTable.forName(spark, valid_output_table_name)
        .alias("target")
        .merge(
            source=batch_df.alias("source"),
            condition="""
                target.geolocation_zip_code_prefix = source.geolocation_zip_code_prefix
            AND target.geolocation_lat = source.geolocation_lat
            AND target.geolocation_lng = source.geolocation_lng
            AND target.geolocation_city = source.geolocation_city
            AND target.geolocation_state = source.geolocation_state
            AND target.IsActive = true
            AND source._merge_key = 1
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
            values=insert_mapping
        )
        .execute()
    )


# COMMAND ----------

def transform_batch(batch_df:DataFrame, batch_id:int):
    spark_session = batch_df.sparkSession
    norm_city_df = norm_city(batch_df,batch_id)
    transform_df = check_quality(norm_city_df,batch_id)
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
# MAGIC from silver.geolocation

# COMMAND ----------

