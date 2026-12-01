# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Company_Hiring
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Sahithi Gudivada |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | <ul><li> ultra_jobsintel.silver.fact_jobs <li> ultra_jobsintel.silver.dim_company</ul> |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_company_hiring |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada | Created Initial Version |

# COMMAND ----------

# DBTITLE 1,Import modules
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Read Fact and company data

target_table = "ultra_jobsintel.gold.agg_company_hiring"

fact_df = (
    spark.table("ultra_jobsintel.silver.fact_jobs")
    .filter(col("IS_CURRENT") & col("POSTED_DT").isNotNull())
)

company_df = (
    spark.table("ultra_jobsintel.silver.dim_company")
    .select(
        col("COMPANY_KEY").alias("DC_COMPANY_KEY"),
        coalesce(nullif(trim(col("COMPANY_NAME")), lit("")), lit("Unknown")).alias("COMPANY_NAME"),
    )
)

salary_mid = (coalesce(col("MIN_SALARY"), col("MAX_SALARY")) + coalesce(col("MAX_SALARY"), col("MIN_SALARY"))) / 2

# COMMAND ----------

# DBTITLE 1,Join the Dataframes
joined = fact_df.alias("f") \
            .join(company_df, col("f.COMPANY_KEY") == col("DC_COMPANY_KEY"), "left") \
            .withColumn(
                "ANNUAL_SALARY",
                when(salary_mid.isNull() | (salary_mid <= 0), None)
                .when(lower(coalesce(col("SALARY_UNIT"), lit(""))).contains("month"), salary_mid * 12)
                .otherwise(salary_mid),
            ) \
            .withColumn("POST_YEAR", year(col("f.POSTED_DT")).cast("int")) \
            .withColumn("POST_MONTH", month(col("f.POSTED_DT")).cast("int"))

# COMMAND ----------

# DBTITLE 1,Group the data
agg_df = joined \
            .groupBy("DC_COMPANY_KEY", "COMPANY_NAME", "POST_YEAR", "POST_MONTH") \
            .agg(
                count(lit(1)).cast("long").alias("TOTAL_JOBS"),
                sum(coalesce(col("f.NUM_OF_OPENINGS"), lit(0))).cast("long").alias("TOTAL_OPENINGS"),
                avg("ANNUAL_SALARY").cast("decimal(18,2)").alias("AVERAGE_SALARY"),
                sum(when(lower(coalesce(col("f.WORK_MODE"), lit(""))).contains("remote"), 1).otherwise(0)).cast("long").alias("REMOTE_JOBS"),
                sum(when(lower(coalesce(col("f.JOB_TYPE"), lit(""))).contains("internship"), 1).otherwise(0)).cast("long").alias("INTERNSHIP_JOBS"),
            ) \
            .withColumn("COMPANY_KEY_G", xxhash64(col("DC_COMPANY_KEY"))) \
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

# DBTITLE 1,Build the final Dataframe
gold_agg_df = agg_df \
                .select(
                    col("COMPANY_KEY_G").alias("COMPANY_KEY"),
                    col("COMPANY_NAME"),
                    col("POST_YEAR").alias("YEAR"),
                    col("POST_MONTH").alias("MONTH"),
                    col("TOTAL_JOBS"), 
                    col("TOTAL_OPENINGS"),
                    col("AVERAGE_SALARY"),
                    col("REMOTE_JOBS"), 
                    col("INTERNSHIP_JOBS"),
                    col("BD_CREATE_DT_TM"), 
                    col("BD_UPDATE_DT_TM")
                )

# COMMAND ----------

gold_agg_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
print(f"Rows written: {gold_agg_df.count()}")

# COMMAND ----------

# DBTITLE 1,Validate
bad_rows = (
    gold_agg_df
    .filter((col("TOTAL_OPENINGS") < 0) | col("COMPANY_NAME").isNull())
    .count()
)
print(f"groups with negative openings or missing company name: {bad_rows}")

display(gold_agg_df.orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))
