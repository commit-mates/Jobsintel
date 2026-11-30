# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Salary_Trends
# MAGIC
# MAGIC **Jira:** [JP-15 – Build Table: Aggregated Salary Trends in Gold Layer](https://yateed1437.atlassian.net/browse/JP-15)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-15) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs (current SCD2 versions) |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_salary_trends |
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

target_table = "ultra_jobsintel.gold.agg_salary_trends"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)

# Salary normalised to ANNUAL INR before aggregation (JP-15):
# midpoint of MIN/MAX (either side may be missing), monthly units x 12.
# NULL when undisclosed (both bounds missing) or unpaid (<= 0) -
# unpaid internships and undisclosed salaries are excluded from the salary statistics
# but still counted in TOTAL_JOBS.
salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2
annual_salary = (
    when(salary_mid.isNull() | (salary_mid <= 0), None)
    .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
    .otherwise(salary_mid)
)

# Experience buckets (JP-15) derived from MIN_EXPERIENCE (entry requirement):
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
    .withColumn("ANNUAL_SALARY", annual_salary)
    # No role dimension exists in Silver yet - the role key hashes the normalised title
    .withColumn("JOB_ROLE_KEY", xxhash64(lower(trim(coalesce(col("JOB_TITLE"), lit(""))))))
    .withColumn("EXPERIENCE_BUCKET", experience_bucket)
    # Silver LOCATION_KEY is a STRING md5; hashed to BIGINT per the JP-15 schema
    .withColumn("LOCATION_KEY_G", xxhash64(col("LOCATION_KEY")))
    .withColumn("POST_YEAR", year(col("POSTED_DT")).cast("int"))
    .withColumn("POST_MONTH", month(col("POSTED_DT")).cast("int"))
)

# min/max/avg/median ignore NULLs, so only disclosed paid salaries feed the statistics.
agg_df = (
    per_posting.groupBy("POST_YEAR", "POST_MONTH", "JOB_ROLE_KEY", "EXPERIENCE_BUCKET", "LOCATION_KEY_G")
    .agg(
        count(lit(1)).cast("long").alias("TOTAL_JOBS"),
        min("ANNUAL_SALARY").cast("decimal(18,2)").alias("MIN_SALARY"),
        max("ANNUAL_SALARY").cast("decimal(18,2)").alias("MAX_SALARY"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
        median("ANNUAL_SALARY").cast("decimal(18,2)").alias("MEDIAN_SALARY"),
    )
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

agg_df.select(
    col("POST_YEAR").alias("YEAR"),
    col("POST_MONTH").alias("MONTH"),
    "JOB_ROLE_KEY", "EXPERIENCE_BUCKET",
    col("LOCATION_KEY_G").alias("LOCATION_KEY"),
    "TOTAL_JOBS", "MIN_SALARY", "MAX_SALARY", "AVERAGE_SALARY", "MEDIAN_SALARY",
    "BD_CREATE_DT_TM", "BD_UPDATE_DT_TM",
).createOrReplaceTempView("gold_agg")

spark.sql(f"INSERT OVERWRITE {target_table} SELECT * FROM gold_agg")
print(f"rows written: {spark.table(target_table).count()}")

# COMMAND ----------

# DBTITLE 1,Validate
# Invariant: a group with all-NULL salaries (undisclosed/unpaid only) must have NULL stats but a non-zero TOTAL_JOBS.
bad_stats = (
    spark.table(target_table)
    .filter(
        (col("MIN_SALARY").isNull() & (col("TOTAL_JOBS") == 0))
        | (col("MIN_SALARY").isNotNull() & (col("MEDIAN_SALARY").isNull()))
    )
    .count()
)
print(f"groups with inconsistent salary stats: {bad_stats}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH")).limit(10))
