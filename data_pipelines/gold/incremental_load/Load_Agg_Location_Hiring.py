# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Location_Hiring
# MAGIC
# MAGIC **Jira:** [JP-16 – Build Table: Aggregated Location Hiring in Gold Layer](https://yateed1437.atlassian.net/browse/JP-16)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-16) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs (current SCD2 versions) + ultra_jobsintel.silver.site_profile |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_location_hiring |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Created Initial Version |

# COMMAND ----------

# DBTITLE 1,Aggregate and Load (Full Refresh)
from pyspark.sql.functions import *

target_table = "ultra_jobsintel.gold.agg_location_hiring"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)
site_df = (
    spark.table("ultra_jobsintel.silver.site_profile")
    .select(
        col("LOCATION_KEY").alias("SP_LOCATION_KEY"),
        coalesce(nullif(trim(col("CITY")), ""), "Unknown").alias("CITY"),
        coalesce(nullif(trim(col("STATE")), ""), "Unknown").alias("STATE"),
        coalesce(nullif(trim(col("COUNTRY")), ""), "Unknown").alias("COUNTRY"),
    )
)

# Salary normalised to annual INR (midpoint of MIN/MAX, monthly units x 12,
# NULL when undisclosed or unpaid).
salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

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
    # On-site = a known work mode that is neither remote nor hybrid;
    # postings without a work mode are counted in TOTAL_JOBS only (not in any mode column).
    .withColumn("IS_ONSITE", col("f.WORK_MODE").isNotNull() & ~col("IS_REMOTE") & ~col("IS_HYBRID"))
)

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

agg_df.select(
    "CITY", "STATE", "COUNTRY",
    col("POST_YEAR").alias("YEAR"),
    col("POST_MONTH").alias("MONTH"),
    "TOTAL_JOBS", "TOTAL_OPENINGS", "AVERAGE_SALARY", "REMOTE_JOBS", "ONSITE_JOBS", "HYBRID_JOBS",
    "BD_CREATE_DT_TM", "BD_UPDATE_DT_TM",
).createOrReplaceTempView("gold_agg")

spark.sql(f"INSERT OVERWRITE {target_table} SELECT * FROM gold_agg")
print(f"rows written: {spark.table(target_table).count()}")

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
