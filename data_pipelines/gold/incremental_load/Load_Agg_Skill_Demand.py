# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Skill_Demand
# MAGIC
# MAGIC **Jira:** [JP-14 – Build Table: Aggregated Skill Demand in Gold Layer](https://yateed1437.atlassian.net/browse/JP-14)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-14) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.dim_job_skill + ultra_jobsintel.silver.fact_jobs (current SCD2 versions) |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_skill_demand |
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
from pyspark.sql.window import Window

target_table = "ultra_jobsintel.gold.agg_skill_demand"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)
skills_df = (
    spark.table("ultra_jobsintel.silver.dim_job_skill")
    .filter(col("SKILL_NAME").isNotNull() & (trim(col("SKILL_NAME")) != ""))
)

# Salary normalised to annual INR (midpoint of MIN/MAX, monthly units x 12,
# NULL when undisclosed or unpaid).
salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

per_posting = (
    fact_df.alias("f")
    # dim_job_skill is a bridge: join on the fact business key (SOURCE_ID + JOB_ID)
    .join(skills_df.alias("s"), (col("f.SOURCE_ID") == col("s.SOURCE_ID")) & (col("f.JOB_ID") == col("s.JOB_ID")))
    .select(
        col("f.SOURCE_ID").alias("SOURCE_ID"),
        col("f.JOB_ID").alias("JOB_ID"),
        col("f.NUM_OF_OPENINGS").alias("NUM_OF_OPENINGS"),
        col("f.WORK_MODE").alias("WORK_MODE"),
        col("f.SALARY_UNIT").alias("SALARY_UNIT"),
        col("f.MIN_SALARY").alias("MIN_SALARY"),
        col("f.MAX_SALARY").alias("MAX_SALARY"),
        year(col("f.POSTED_DT")).cast("int").alias("POST_YEAR"),
        month(col("f.POSTED_DT")).cast("int").alias("POST_MONTH"),
        trim(col("s.SKILL_NAME")).alias("SKILL_NAME"),
    )
    .withColumn(
        "ANNUAL_SALARY",
        when(salary_mid.isNull() | (salary_mid <= 0), None)
        .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
        .otherwise(salary_mid),
    )
)

agg_df = (
    per_posting.groupBy("POST_YEAR", "POST_MONTH", "SKILL_NAME")
    .agg(
        count(distinct(concat_ws("|", col("SOURCE_ID"), col("JOB_ID")))).cast("long").alias("TOTAL_JOB_POSTINGS"),
        sum(coalesce(col("NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
        sum(when(lower(coalesce(col("WORK_MODE"), lit(""))).contains("remote"), 1).otherwise(0)).cast("long").alias("REMOTE_JOB_COUNT"),
    )
)

# SKILL_DEMAND_RANK: dense rank by postings within the year+month (1 = most in demand).
agg_df = agg_df.withColumn(
    "SKILL_DEMAND_RANK",
    dense_rank().over(Window.partitionBy("POST_YEAR", "POST_MONTH").orderBy(col("TOTAL_JOB_POSTINGS").desc())),
)

# Gold SKILL_KEY is per SKILL (story schema), unlike silver.dim_job_skill.SKILL_KEY which is per posting.
final_df = (
    agg_df
    .withColumn("SKILL_KEY", xxhash64(lower(col("SKILL_NAME"))))
    .withColumn("SKILL_CATEGORY", lit(None).cast("string"))
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
    .select(
        "SKILL_KEY", "SKILL_NAME", "SKILL_CATEGORY",
        col("POST_YEAR").alias("YEAR"), col("POST_MONTH").alias("MONTH"),
        "TOTAL_JOB_POSTINGS", "TOTAL_OPENINGS", "AVERAGE_SALARY", "REMOTE_JOB_COUNT", "SKILL_DEMAND_RANK",
        "BD_CREATE_DT_TM", "BD_UPDATE_DT_TM",
    )
)

final_df.createOrReplaceTempView("gold_agg")
spark.sql(f"INSERT OVERWRITE {target_table} SELECT * FROM gold_agg")
print(f"rows written: {spark.table(target_table).count()}")

# COMMAND ----------

# DBTITLE 1,Validate
# Invariant: SKILL_DEMAND_RANK must be dense (no gaps) within each year+month.
rank_gaps = (
    spark.table(target_table)
    .groupBy("YEAR", "MONTH")
    .agg(max("SKILL_DEMAND_RANK").alias("MAX_RANK"), countDistinct("SKILL_DEMAND_RANK").alias("N_RANKS"))
    .filter(col("MAX_RANK") != col("N_RANKS"))
    .count()
)
print(f"month groups with rank gaps: {rank_gaps}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH")).limit(10))
