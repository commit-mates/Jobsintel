# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Salary_Trends
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Sahithi Gudivada |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy** | Full refresh |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_salary_trends |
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
target_table = "ultra_jobsintel.gold.agg_salary_trends"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)

salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

annual_salary = (
    when(salary_mid.isNull() | (salary_mid <= 0), None)
    .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
    .otherwise(salary_mid)
)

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
    .withColumn("JOB_ROLE_KEY", xxhash64(lower(trim(coalesce(col("JOB_TITLE"), lit(""))))))
    .withColumn("EXPERIENCE_BUCKET", experience_bucket)
    .withColumn("LOCATION_KEY_G", xxhash64(col("LOCATION_KEY")))
    .withColumn("POST_YEAR", year(col("POSTED_DT")).cast("int"))
    .withColumn("POST_MONTH", month(col("POSTED_DT")).cast("int"))
)

# COMMAND ----------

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

gold_agg_df = agg_df \
                    .select(
                        col("POST_YEAR").alias("YEAR"),
                        col("POST_MONTH").alias("MONTH"),
                        col("JOB_ROLE_KEY"), 
                        col("EXPERIENCE_BUCKET"),
                        col("LOCATION_KEY_G").alias("LOCATION_KEY"),
                        col("TOTAL_JOBS"),
                        col("MIN_SALARY"), 
                        col("MAX_SALARY"), 
                        col("AVERAGE_SALARY"),
                        col("MEDIAN_SALARY"),
                        col("BD_CREATE_DT_TM"),
                        col("BD_UPDATE_DT_TM")
                    )

# COMMAND ----------

# DBTITLE 1,Appending into the table
gold_agg_df.write.mode("overwrite").format("delta").saveAsTable(target_table)
print(f"rows written: {gold_agg_df.count()}")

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
