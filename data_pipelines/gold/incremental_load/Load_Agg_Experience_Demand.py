# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Experience_Demand
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Sahithi Gudivada |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy** | Full refresh |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_experience_demand |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada | Created Initial Version |

# COMMAND ----------

# DBTITLE 1,import modules
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Aggregate
target_table = "ultra_jobsintel.gold.agg_experience_demand"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)

salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

experience_bucket = (
    when(col("MIN_EXPERIENCE").isNull(), "Not Disclosed")
    .when(col("MIN_EXPERIENCE") <= 1, "Fresher")
    .when(col("MIN_EXPERIENCE") <= 3, "Junior")
    .when(col("MIN_EXPERIENCE") <= 6, "Mid-Level")
    .when(col("MIN_EXPERIENCE") <= 10, "Senior")
    .otherwise("Expert")
)

# COMMAND ----------

per_posting = fact_df \
                .withColumn(
                    "ANNUAL_SALARY",
                    when(salary_mid.isNull() | (salary_mid <= 0), None)
                    .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
                    .otherwise(salary_mid),
                ) \
                .withColumn("JOB_CATEGORY_N", coalesce(nullif(trim(col("JOB_CATEGORY")), lit("")), lit("Uncategorized"))) \
                .withColumn("EXPERIENCE_BUCKET", experience_bucket) \
                .withColumn("POST_YEAR", year(col("POSTED_DT")).cast("int")) \
                .withColumn("POST_MONTH", month(col("POSTED_DT")).cast("int"))

# COMMAND ----------

agg_df = per_posting \
            .groupBy("POST_YEAR", "POST_MONTH", "JOB_CATEGORY_N", "EXPERIENCE_BUCKET") \
            .agg(
                count(lit(1)).cast("long").alias("TOTAL_JOBS"),
                sum(coalesce(col("NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
                avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
            ) \
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

# DBTITLE 1,Final Aggregated Dataframe
gold_exp_agg_df = agg_df \
                    .select(
                        col("POST_YEAR").alias("YEAR"),
                        col("POST_MONTH").alias("MONTH"),
                        col("JOB_CATEGORY_N").alias("JOB_CATEGORY"),
                        col("EXPERIENCE_BUCKET"),
                        col("TOTAL_JOBS"), 
                        col("TOTAL_OPENINGS"), 
                        col("AVERAGE_SALARY"),
                        col("BD_CREATE_DT_TM"), 
                        col("BD_UPDATE_DT_TM")
                    )

# COMMAND ----------

gold_exp_agg_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
print(f"Rows written: {gold_exp_agg_df.count()}")

# COMMAND ----------

# DBTITLE 1,Validate
valid_buckets = ["Fresher", "Junior", "Mid-Level", "Senior", "Expert", "Not Disclosed"]
bad_buckets = (
    spark.table(target_table)
    .filter(~col("EXPERIENCE_BUCKET").isin(valid_buckets))
    .count()
)
print(f"rows with an invalid experience bucket: {bad_buckets}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))
