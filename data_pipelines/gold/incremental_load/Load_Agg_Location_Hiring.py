# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Location_Hiring
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Sahithi Gudivada |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy** | Full refresh |
# MAGIC | **Source** | <ul> <li>ultra_jobsintel.silver.fact_jobs <li >ultra_jobsintel.silver.site_profile </ul>|
# MAGIC | **Target** | ultra_jobsintel.gold.agg_location_hiring |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada | Created Initial Version |

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Aggregate and Load (Full Refresh)
target_table = "ultra_jobsintel.gold.agg_location_hiring"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)
site_df = (
    spark.table("ultra_jobsintel.silver.site_profile")
    .select(
        col("LOCATION_KEY").alias("SP_LOCATION_KEY"),
        coalesce(nullif(trim(col("CITY")), lit("")), lit("Unknown")).alias("CITY"),
        coalesce(nullif(trim(col("STATE")), lit("")), lit("Unknown")).alias("STATE"),
        coalesce(nullif(trim(col("COUNTRY")), lit((""))), lit("Unknown")).alias("COUNTRY"),
    )
)

salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

# COMMAND ----------

joined = (
    fact_df.alias("f")
    .join(site_df, col("f.LOCATION_KEY") == col("SP_LOCATION_KEY"), "left")
    .withColumn(
        "ANNUAL_SALARY",
        when(salary_mid.isNull() | (salary_mid <= 0), None)
        .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
        .otherwise(salary_mid),
    )
    .withColumn("POST_YEAR", year(col("f.POSTED_DT")).cast("int"))
    .withColumn("POST_MONTH", month(col("f.POSTED_DT")).cast("int"))
    .withColumn("IS_REMOTE", lower(coalesce(col("f.WORK_MODE"), lit(""))).contains("remote"))
    .withColumn("IS_HYBRID", lower(coalesce(col("f.WORK_MODE"), lit(""))).contains("hybrid"))
    .withColumn("IS_ONSITE", col("f.WORK_MODE").isNotNull() & ~col("IS_REMOTE") & ~col("IS_HYBRID"))
)

# COMMAND ----------

agg_df = (
    joined.groupBy("CITY", "STATE", "COUNTRY", "POST_YEAR", "POST_MONTH")
    .agg(
        count(lit(1)).cast("long").alias("TOTAL_JOBS"),
        sum(coalesce(col("f.NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
        sum(when(col("IS_REMOTE"), 1).otherwise(0)).cast("long").alias("REMOTE_JOBS"),
        sum(when(col("IS_ONSITE"), 1).otherwise(0)).cast("long").alias("ONSITE_JOBS"),
        sum(when(col("IS_HYBRID"), 1).otherwise(0)).cast("long").alias("HYBRID_JOBS"),
    )
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

# COMMAND ----------

gold_agg_df = agg_df \
                .select(
                    col("CITY"), 
                    col("STATE"), 
                    col("COUNTRY"),
                    col("POST_YEAR").alias("YEAR"),
                    col("POST_MONTH").alias("MONTH"),
                    col("TOTAL_JOBS"), 
                    col("TOTAL_OPENINGS"),
                    col("AVERAGE_SALARY"),
                    col("REMOTE_JOBS"), 
                    col("ONSITE_JOBS"),
                    col("HYBRID_JOBS"),
                    col("BD_CREATE_DT_TM"),
                    col( "BD_UPDATE_DT_TM")
                )

# COMMAND ----------

gold_agg_df.write.mode("overwrite").saveAsTable(target_table)
print(f"rows written: {gold_agg_df.count()}")

# COMMAND ----------

# DBTITLE 1,Validate
# Invariant: mode counts can never exceed TOTAL_JOBS (postings without a known mode
# fall outside all three columns).
bad_modes = (
    spark.table(target_table)
    .filter((col("REMOTE_JOBS") + col("ONSITE_JOBS") + col("HYBRID_JOBS")) > col("TOTAL_JOBS"))
    .count()
)
print(f"groups where mode counts exceed TOTAL_JOBS: {bad_modes}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))
