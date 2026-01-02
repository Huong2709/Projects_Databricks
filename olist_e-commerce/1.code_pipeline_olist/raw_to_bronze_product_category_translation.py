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
from pyspark.sql.types import *
import os

# COMMAND ----------

source_path = "/Volumes/olist/bronze/olist_raw_data/batch_product_category_translation"
file_format = "csv"
table_name = f"{BRONZE}.product_category_translation"

checkpoint_path = "/Volumes/olist/bronze/checkpoints/product_category_translation"
schema_path = "/Volumes/olist/bronze/checkpoints/product_category_translation_schema"

# COMMAND ----------

# # Deletes the entire SalesStreaming folder and everything inside it from DBFS (Databricks File System), if it exists.
# dbutils.fs.rm(os.path.join(checkpoint_path), recurse=True)
# dbutils.fs.rm(os.path.join(schema_path), recurse=True)

# COMMAND ----------

# Ensures that the folder folders exists in DBFS (Databricks File System)
dbutils.fs.mkdirs(checkpoint_path)
dbutils.fs.mkdirs(schema_path)

# COMMAND ----------

# %sql
# drop table if exists olist.bronze.product_category_translation

# COMMAND ----------

# df = (
#     spark.read
#     .option("header", "true")
#     .option("multiLine", True)        # ⭐ allow newline inside quoted field
#     .option("quote", '"')             # default, explicit for clarity
#     .option("escape", '"')            # handle escaped quotes
#     .option("mode", "PERMISSIVE")     # safe fallback
#     .csv(source_path)
#     .withColumn("_ingest_time", current_timestamp())
#     .withColumn("_source_file", lit("batch"))
# )

# df.write.mode("overwrite").format("delta").saveAsTable(table_name)


# COMMAND ----------

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", file_format)
    
    # Auto Loader metadata
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")

    # CSV reader options (IMPORTANT)
    .option("header", "true")
    .option("multiLine", "true")     # handles newline inside quoted cell
    .option("quote", '"')
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    
    .load(source_path)
    .withColumn("_ingest_time", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
)

write_stream = (
    df
    .writeStream
    # Process all available files once and then stop
    .trigger(availableNow=True)
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    # Allow schema evolution when writing to the target table
    .option("mergeSchema", "true")
    .toTable(table_name)
)

# Block execution and wait until the streaming query finishes or is stopped
write_stream.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from bronze.product_category_translation
# MAGIC limit 5

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*)
# MAGIC from bronze.product_category_translation

# COMMAND ----------

