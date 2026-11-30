# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Experience_Demand
# MAGIC
# MAGIC **Jira:** [JP-18 – Build Table: Aggregated Experience Demand in Gold Layer](https://yateed1437.atlassian.net/browse/JP-18)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-18) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs (current SCD2 versions) |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_experience_demand |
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

target_table = "ultra_jobsintel.gold.agg_experience_demand"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)

# Salary normalised to annual INR (midpoint of MIN/MAX, monthly units x 12,
# NULL when undisclosed or unpaid).
salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

# Experience buckets (same definition as JP-15) derived from MIN_EXPERIENCE (entry requirement):
# Fresher 0-1 / Junior 2-3 / Mid-Level 4-6 / Senior 7-10 / Expert 10+ years.
experience_bucket = (
    when(col("MIN_EXPERIENCE").isNull(), "Not Disclosed")
    .when(col("MIN_EXPERIENCE") <= 1, "Fresher")
    .when(col("MIN_EXPERIENCE") <= 3, "Junior")
    .when(col("MIN_EXPERIENCE") <= 6, "Mid-Level")
    .when(col("MIN_EXPERIENCE") <= 10, "Senior")
    .otherwise("Expert")
)

per_posting = (
    fact_df
    .withColumn(
        "ANNUAL_SALARY",
        when(salary_mid.isNull() | (salary_mid <= 0), None)
        .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
        .otherwise(salary_mid),
    )
    .withColumn("JOB_CATEGORY_N", coalesce(nullif(trim(col("JOB_CATEGORY")), ""), "Uncategorized"))
    .withColumn("EXPERIENCE_BUCKET", experience_bucket)
    .withColumn("POST_YEAR", year(col("POSTED_DT")).cast("int"))
    .withColumn("POST_MONTH", month(col("POSTED_DT")).cast("int"))
)

agg_df = (
    per_posting.groupBy("POST_YEAR", "POST_MONTH", "JOB_CATEGORY_N", "EXPERIENCE_BUCKET")
    .agg(
        count(lit(1)).cast("long").alias("TOTAL_JOBS"),
        sum(coalesce(col("NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
    )
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

agg_df.select(
    col("POST_YEAR").alias("YEAR"),
    col("POST_MONTH").alias("MONTH"),
    col("JOB_CATEGORY_N").alias("JOB_CATEGORY"),
    "EXPERIENCE_BUCKET",
    "TOTAL_JOBS", "TOTAL_OPENINGS", "AVERAGE_SALARY",
    "BD_CREATE_DT_TM", "BD_UPDATE_DT_TM",
).createOrReplaceTempView("gold_agg")

spark.sql(f"INSERT OVERWRITE {target_table} SELECT * FROM gold_agg")
print(f"rows written: {spark.table(target_table).count()}")

# COMMAND ----------

# DBTITLE 1,Validate
# Invariant: every row must carry one of the six defined experience buckets.
valid_buckets = ["Fresher", "Junior", "Mid-Level", "Senior", "Expert", "Not Disclosed"]
bad_buckets = (
    spark.table(target_table)
    .filter(~col("EXPERIENCE_BUCKET").isin(valid_buckets))
    .count()
)
print(f"rows with an invalid experience bucket: {bad_buckets}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))
