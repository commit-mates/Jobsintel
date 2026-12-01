# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Skill_Demand
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Sahithi Gudivada |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy** | Full refresh |
# MAGIC | **Source** | <ul> <li> ultra_jobsintel.silver.dim_job_skill <li> ultra_jobsintel.silver.fact_jobs </ul>|
# MAGIC | **Target** | ultra_jobsintel.gold.agg_skill_demand |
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
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Aggregate and Load (Full Refresh)
target_table = "ultra_jobsintel.gold.agg_skill_demand"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)
skills_df = (
    spark.table("ultra_jobsintel.silver.dim_job_skill")
    .filter(col("SKILL_NAME").isNotNull() & (trim(col("SKILL_NAME")) != ""))
)

salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

per_posting = (
    fact_df.alias("f")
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

# COMMAND ----------

agg_df = (
    per_posting.groupBy("POST_YEAR", "POST_MONTH", "SKILL_NAME")
    .agg(
        count_distinct(concat_ws("|", col("SOURCE_ID"), col("JOB_ID"))).cast("long").alias("TOTAL_JOB_POSTINGS"),
        sum(coalesce(col("NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
        avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
        sum(when(lower(coalesce(col("WORK_MODE"), lit(""))).contains("remote"), 1).otherwise(0)).cast("long").alias("REMOTE_JOB_COUNT"),
    )
)

# COMMAND ----------

rnk_agg_df = agg_df.withColumn(
    "SKILL_DEMAND_RANK",
    dense_rank().over(Window.partitionBy("POST_YEAR", "POST_MONTH").orderBy(col("TOTAL_JOB_POSTINGS").desc())),
)

# COMMAND ----------

final_df = rnk_agg_df \
            .withColumn("SKILL_KEY", xxhash64(lower(col("SKILL_NAME")))) \
            .withColumn("SKILL_CATEGORY", lit(None).cast("string")) \
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp()) \
            .select(
                col("SKILL_KEY"), 
                col("SKILL_NAME"), 
                col("SKILL_CATEGORY"),
                col("POST_YEAR").alias("YEAR"), 
                col("POST_MONTH").alias("MONTH"),
                col("TOTAL_JOB_POSTINGS"), 
                col("TOTAL_OPENINGS"), 
                col("AVERAGE_SALARY"), 
                col("REMOTE_JOB_COUNT"), 
                col("SKILL_DEMAND_RANK"),
                col("BD_CREATE_DT_TM"), 
                col("BD_UPDATE_DT_TM")
            )

final_df.write.mode("overwrite").saveAsTable(target_table)
print(f"rows written: {final_df.count()}")

# COMMAND ----------

# DBTITLE 1,Validate
rank_gaps = (
    spark.table(target_table)
    .groupBy("YEAR", "MONTH")
    .agg(max("SKILL_DEMAND_RANK").alias("MAX_RANK"), countDistinct("SKILL_DEMAND_RANK").alias("N_RANKS"))
    .filter(col("MAX_RANK") != col("N_RANKS"))
    .count()
)
print(f"month groups with rank gaps: {rank_gaps}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH")).limit(10))
