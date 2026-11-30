# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Curated_Dim_Date
# MAGIC
# MAGIC **Jira:** [JP-10 – Build Table: Date Dimension in Silver Layer](https://yateed1437.atlassian.net/browse/JP-10)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Yateesh Chandra      |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-10) |
# MAGIC | **Load Strategy**     | Upsert (SCD Type 1)  |
# MAGIC | **Source**            | Generated via PySpark (no source table) |
# MAGIC | **Target**            | ultra_jobsintel.silver.dim_date |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra  | Created Initial Version|

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Initialize Variables
target_table = "ultra_jobsintel.silver.dim_date"
target_dim_date_df = spark.table(target_table)

# Date range covered by the dimension (configurable).
# Choice: 2015-01-01 to 2035-12-31 - spans all job-posting data currently in Silver with headroom.
date_start = "2015-01-01"
date_end = "2035-12-31"

# COMMAND ----------

# DBTITLE 1,Generate the Date Dimension
dim_date_curated_df = (
    spark.sql(f"""
        SELECT explode(sequence(to_date('{date_start}'), to_date('{date_end}'), interval 1 day)) AS FULL_DATE
    """)
    .select(
        date_format("FULL_DATE", "yyyyMMdd").cast("int").alias("DATE_KEY"),
        col("FULL_DATE").alias("FULL_DATE"),
        date_format("FULL_DATE", "EEEE").alias("DAY_OF_WEEK"),
        month("FULL_DATE").alias("MONTH"),
        date_format("FULL_DATE", "MMMM").alias("MONTH_NAME"),
        quarter("FULL_DATE").alias("QUARTER"),
        year("FULL_DATE").alias("YEAR"),
        dayofweek("FULL_DATE").isin(1, 7).alias("IS_WEEKEND"),
    )
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
# Date attributes are immutable; a matched row only refreshes BD_UPDATE_DT_TM (BD_CREATE_DT_TM is never updated).
dim_date_curated_df \
    .mergeInto(
        target_table,
        dim_date_curated_df.DATE_KEY == col(f"{target_table}.DATE_KEY")
    ) \
    .whenMatched(
        (dim_date_curated_df.FULL_DATE != col(f"{target_table}.FULL_DATE"))
        | (dim_date_curated_df.DAY_OF_WEEK != col(f"{target_table}.DAY_OF_WEEK"))
        | (dim_date_curated_df.MONTH != col(f"{target_table}.MONTH"))
        | (dim_date_curated_df.MONTH_NAME != col(f"{target_table}.MONTH_NAME"))
        | (dim_date_curated_df.QUARTER != col(f"{target_table}.QUARTER"))
        | (dim_date_curated_df.YEAR != col(f"{target_table}.YEAR"))
        | (dim_date_curated_df.IS_WEEKEND != col(f"{target_table}.IS_WEEKEND"))
    ).update(
        {
            "BD_UPDATE_DT_TM": dim_date_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
