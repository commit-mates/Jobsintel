# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Job_Portal_Performance
# MAGIC
# MAGIC **Jira:** [JP-19 – Build Table: Aggregated Job Portal Performance in Gold Layer](https://yateed1437.atlassian.net/browse/JP-19)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-19) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs + dim_source + the six curated silver.*_jobs tables (description flag) |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_job_portal_performance |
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

target_table = "ultra_jobsintel.gold.agg_job_portal_performance"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)
source_df = (
    spark.table("ultra_jobsintel.silver.dim_source")
    .select(col("SOURCE_ID").alias("DS_SOURCE_ID"), col("SOURCE_TYPE").alias("SOURCE_NAME"))
)

# DESCRIPTION lives in the curated tables, not in fact_jobs: build a per-posting
# description flag from all six portals and join on the fact business key.
# A posting whose curated row is no longer present counts as 0 (known limitation).
curated_tables = [
    (1, "apna_jobs"),
    (2, "freshersworld_jobs"),
    (3, "jobcliff_jobs"),
    (4, "unstop_jobs"),
    (5, "joinsaarthi_jobs"),
    (6, "cutshort_jobs"),
]
desc_dfs = [
    (
        spark.table(f"ultra_jobsintel.silver.{tbl}")
        .select(
            col("JOB_ID").cast("string").alias("JOB_ID"),
            lit(source_id).alias("SOURCE_ID"),
            when(col("DESCRIPTION").isNotNull() & (trim(col("DESCRIPTION")) != ""), 1).otherwise(0).alias("HAS_DESC"),
        )
    )
    for source_id, tbl in curated_tables
]
desc_df = desc_dfs[0]
for d in desc_dfs[1:]:
    desc_df = desc_df.unionByName(d)
desc_df = desc_df.groupBy("SOURCE_ID", "JOB_ID").agg(max("HAS_DESC").alias("HAS_DESC"))

# Salary normalised to annual INR (midpoint of MIN/MAX, monthly units x 12,
# NULL when undisclosed or unpaid).
salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

joined = (
    fact_df.alias("f")
    .join(source_df, col("f.SOURCE_ID") == col("DS_SOURCE_ID"), "left")
    .join(desc_df.alias("d"), (col("f.SOURCE_ID") == col("d.SOURCE_ID")) & (col("f.JOB_ID") == col("d.JOB_ID")), "left")
    .withColumn(
        "ANNUAL_SALARY",
        when(salary_mid.isNull() | (salary_mid <= 0), None)
        .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
        .otherwise(salary_mid),
    )
    .withColumn("POST_YEAR", year(col("f.POSTED_DT")).cast("int"))
    .withColumn("POST_MONTH", month(col("f.POSTED_DT")).cast("int"))
)

agg_df = (
    joined.groupBy("SOURCE_NAME", "POST_YEAR", "POST_MONTH")
    .agg(
        count(lit(1)).cast("long").alias("TOTAL_JOBS"),
        sum(when(col("f.EXPIRE_DT").isNull() | (col("f.EXPIRE_DT") >= current_date()), 1).otherwise(0)).cast("long").alias("ACTIVE_JOBS"),
        sum(when(col("ANNUAL_SALARY").isNotNull(), 1).otherwise(0)).cast("long").alias("TOTAL_JOBS_WITH_SALARY"),
        sum(when(lower(coalesce(col("f.WORK_MODE"), lit(""))).contains("remote"), 1).otherwise(0)).cast("long").alias("REMOTE_JOBS"),
        sum(coalesce(col("f.NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
        sum(coalesce(col("d.HAS_DESC"), 0).cast("long")).cast("long").alias("RECORDS_WITH_DESCRIPTION"),
        sum(when(col("f.SKILLS").isNotNull() & (size(col("f.SKILLS")) > 0), 1).otherwise(0)).cast("long").alias("RECORDS_WITH_SKILLS"),
    )
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

agg_df.select(
    coalesce(nullif(trim(col("SOURCE_NAME")), ""), "Unknown").alias("SOURCE_NAME"),
    col("POST_YEAR").alias("YEAR"),
    col("POST_MONTH").alias("MONTH"),
    "TOTAL_JOBS", "ACTIVE_JOBS", "TOTAL_JOBS_WITH_SALARY", "REMOTE_JOBS", "TOTAL_OPENINGS",
    "AVERAGE_SALARY", "RECORDS_WITH_DESCRIPTION", "RECORDS_WITH_SKILLS",
    "BD_CREATE_DT_TM", "BD_UPDATE_DT_TM",
).createOrReplaceTempView("gold_agg")

spark.sql(f"INSERT OVERWRITE {target_table} SELECT * FROM gold_agg")
print(f"rows written: {spark.table(target_table).count()}")

# COMMAND ----------

# DBTITLE 1,Validate
# Invariants: quality counters never exceed TOTAL_JOBS; ACTIVE <= TOTAL.
chk = (
    spark.table(target_table)
    .filter(
        (col("TOTAL_JOBS_WITH_SALARY") > col("TOTAL_JOBS"))
        | (col("REMOTE_JOBS") > col("TOTAL_JOBS"))
        | (col("RECORDS_WITH_DESCRIPTION") > col("TOTAL_JOBS"))
        | (col("RECORDS_WITH_SKILLS") > col("TOTAL_JOBS"))
        | (col("ACTIVE_JOBS") > col("TOTAL_JOBS"))
    )
    .count()
)
print(f"groups with counters exceeding TOTAL_JOBS: {chk}")

print(f"distinct portals in gold: {spark.table(target_table).select('SOURCE_NAME').distinct().count()}")
display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), "SOURCE_NAME").limit(20))
