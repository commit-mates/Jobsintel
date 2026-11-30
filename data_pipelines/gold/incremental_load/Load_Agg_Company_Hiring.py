# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Company_Hiring
# MAGIC
# MAGIC **Jira:** [JP-17 – Build Table: Aggregated Company Hiring in Gold Layer](https://yateed1437.atlassian.net/browse/JP-17)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-17) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs (current SCD2 versions) + ultra_jobsintel.silver.dim_company |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_company_hiring |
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

target_table = "ultra_jobsintel.gold.agg_company_hiring"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)
company_df = (
    spark.table("ultra_jobsintel.silver.dim_company")
    .select(
        col("COMPANY_KEY").alias("DC_COMPANY_KEY"),
        coalesce(nullif(trim(col("COMPANY_NAME")), ""), "Unknown").alias("COMPANY_NAME"),
    )
)

# Salary normalised to annual INR (midpoint of MIN/MAX, monthly units x 12,
# NULL when undisclosed or unpaid).
salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

joined = (
    fact_df.alias("f")
    .join(company_df, col("f.COMPANY_KEY") == col("DC_COMPANY_KEY"), "left")
    .withColumn(
        "ANNUAL_SALARY",
        when(salary_mid.isNull() | (salary_mid <= 0), None)
        .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
        .otherwise(salary_mid),
    )
    .withColumn("POST_YEAR", year(col("f.POSTED_DT")).cast("int"))
    .withColumn("POST_MONTH", month(col("f.POSTED_DT")).cast("int"))
)

# COMPANY_KEY: silver.dim_company uses a STRING md5 key; hashed to BIGINT per the JP-17 schema.
# INDUSTRY: not yet available in Silver - stored as Uncategorized (see dim_company placeholders).
agg_df = (
    joined.groupBy("DC_COMPANY_KEY", "COMPANY_NAME", "POST_YEAR", "POST_MONTH")
    .agg(
        count(lit(1)).cast("long").alias("TOTAL_JOBS"),
        sum(coalesce(col("f.NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
        sum(when(lower(coalesce(col("f.WORK_MODE"), lit(""))).contains("remote"), 1).otherwise(0)).cast("long").alias("REMOTE_JOBS"),
        sum(when(lower(coalesce(col("f.JOB_TYPE"), lit(""))).contains("internship"), 1).otherwise(0)).cast("long").alias("INTERNSHIP_JOBS"),
    )
    .withColumn("COMPANY_KEY_G", xxhash64(col("DC_COMPANY_KEY")))
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

agg_df.select(
    col("COMPANY_KEY_G").alias("COMPANY_KEY"),
    "COMPANY_NAME",
    lit("Uncategorized").alias("INDUSTRY"),
    col("POST_YEAR").alias("YEAR"),
    col("POST_MONTH").alias("MONTH"),
    "TOTAL_JOBS", "TOTAL_OPENINGS", "AVERAGE_SALARY", "REMOTE_JOBS", "INTERNSHIP_JOBS",
    "BD_CREATE_DT_TM", "BD_UPDATE_DT_TM",
).createOrReplaceTempView("gold_agg")

spark.sql(f"INSERT OVERWRITE {target_table} SELECT * FROM gold_agg")
print(f"rows written: {spark.table(target_table).count()}")

# COMMAND ----------

# DBTITLE 1,Validate
# Invariant: TOTAL_OPENINGS must be >= 0 and company names non-null in every group.
bad_rows = (
    spark.table(target_table)
    .filter((col("TOTAL_OPENINGS") < 0) | col("COMPANY_NAME").isNull())
    .count()
)
print(f"groups with negative openings or missing company name: {bad_rows}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))
