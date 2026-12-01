# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Job_Market_Trends
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Sahithi Gudivada |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy** | Full refresh |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_job_market_trends |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada | Created Initial Version |

# COMMAND ----------

# DBTITLE 1,Import libraries
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Load
target_table = "ultra_jobsintel.gold.agg_job_market_trends"

source = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") == True)
)

salary_mid = (col("MIN_SALARY") + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / lit(2)
annual_salary = (
    when(lower(col("SALARY_UNIT")).contains("month"), salary_mid * lit(12))
    .otherwise(salary_mid)
)

work_mode = lower(trim(col("WORK_MODE")))
is_remote = (
    (work_mode.contains("remote") & ~work_mode.contains("not_okay"))
    | work_mode.rlike("wfh|telecommute|work from home")
)

# COMMAND ----------


agg = source \
            .select(
                year(col("POSTED_DT")).alias("YEAR"),
                month(col("POSTED_DT")).alias("MONTH"),
                col("SOURCE_ID").alias("SOURCE_TYPE"),
                coalesce(nullif(trim(col("JOB_CATEGORY")), lit("")), lit("Uncategorized")).alias("JOB_CATEGORY"),
                (col("EXPIRE_DT").isNull() | (col("EXPIRE_DT") >= current_timestamp())).alias("IS_ACTIVE"),
                is_remote.alias("IS_REMOTE"),
                annual_salary.alias("ANNUAL_SALARY"),
                coalesce(col("NUM_OF_OPENINGS"), lit(0)).alias("OPENINGS")
            ) \
            .groupBy("YEAR", "MONTH", "SOURCE_TYPE", "JOB_CATEGORY") \
            .agg(
                count(lit(1)).alias("TOTAL_JOBS"),
                sum(when(col("IS_ACTIVE"), lit(1)).otherwise(lit(0))).alias("ACTIVE_JOBS"),
                sum(when(~col("IS_ACTIVE"), lit(1)).otherwise(lit(0))).alias("CLOSED_JOBS"),
                sum(when(col("IS_REMOTE"), lit(1)).otherwise(lit(0))).alias("REMOTE_JOBS"),
                avg(when(col("ANNUAL_SALARY") > lit(0), col("ANNUAL_SALARY"))).cast("float").alias("AVERAGE_SALARY"),
                sum(col("OPENINGS")).alias("TOTAL_OPENINGS"),
            ) \
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

gold_agg_df = agg \
                .select(
                    col("YEAR"),
                    col("MONTH"), 
                    col("SOURCE_TYPE"), 
                    col("JOB_CATEGORY"), 
                    col("TOTAL_JOBS"),
                    col("ACTIVE_JOBS"), 
                    col("CLOSED_JOBS"), 
                    col("REMOTE_JOBS"), 
                    col("AVERAGE_SALARY"),
                    col("TOTAL_OPENINGS"), 
                    col("BD_CREATE_DT_TM"), 
                    col("BD_UPDATE_DT_TM")
                )

# COMMAND ----------

gold_agg_df.write.format("delta").mode("overwrite").saveAsTable(target_table)

print(f"Overwrote {target_table}: {spark.table(target_table).count()} groups "
      f"from {source.count()} current job versions")

# COMMAND ----------

# DBTITLE 1,Validate
broken = (
    spark.table(target_table)
    .filter(col("ACTIVE_JOBS") + col("CLOSED_JOBS") != col("TOTAL_JOBS"))
    .count()
)
print(f"groups where ACTIVE + CLOSED != TOTAL: {broken}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))

# COMMAND ----------

# DBTITLE 1,Business Questions
g = spark.table(target_table)
ds = spark.table("ultra_jobsintel.silver.dim_source").alias("ds")

# 1) How many jobs are posted every month? (latest 12 months)
print("1) Jobs posted per month (latest 12):")
display(
    g.groupBy("YEAR", "MONTH").agg(sum("TOTAL_JOBS").alias("JOBS"))
     .orderBy(desc("YEAR"), desc("MONTH")).limit(12)
)

# 2) Which job categories are growing? (latest month vs the month before)
ym = (
    g.select((col("YEAR") * 100 + col("MONTH")).alias("YM")).distinct()
     .orderBy(desc("YM")).limit(2).collect()
)
if len(ym) == 2:
    cur_ym, prev_ym = ym[0].YM, ym[1].YM
    print(f"2) Category growth, month {cur_ym} vs {prev_ym}:")
    display(
        g.withColumn("YM", col("YEAR") * 100 + col("MONTH"))
         .filter(col("YM").isin(cur_ym, prev_ym))
         .groupBy("JOB_CATEGORY").pivot("YM").agg(sum("TOTAL_JOBS"))
         .withColumn("GROWTH", coalesce(col(str(cur_ym)), lit(0)) - coalesce(col(str(prev_ym)), lit(0)))
         .orderBy(desc("GROWTH"))
    )
else:
    print("2) Category growth: need at least two distinct months of data")

# 3) Which job portals contribute the most postings?
print("3) Postings by portal (all time):")
display(
    g.alias("g")
     .join(ds, col("g.SOURCE_TYPE") == col("ds.SOURCE_ID"))
     .groupBy(col("ds.SOURCE_TYPE").alias("PORTAL"))
     .agg(sum("g.TOTAL_JOBS").alias("JOBS"))
     .orderBy(desc("JOBS"))
)

# 4) How many jobs are remote?
print("4) Remote jobs per month (latest 12):")
display(
    g.groupBy("YEAR", "MONTH")
     .agg(sum("REMOTE_JOBS").alias("REMOTE_JOBS"), sum("TOTAL_JOBS").alias("TOTAL_JOBS"))
     .withColumn("REMOTE_PCT", round(col("REMOTE_JOBS") * 100 / col("TOTAL_JOBS"), 1))
     .orderBy(desc("YEAR"), desc("MONTH")).limit(12)
)

# 5) How has the number of job openings changed? (latest 12 months)
print("5) Job openings per month (latest 12):")
display(
    g.groupBy("YEAR", "MONTH").agg(sum("TOTAL_OPENINGS").alias("OPENINGS"))
     .orderBy(desc("YEAR"), desc("MONTH")).limit(12)
)
