# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Agg_Job_Market_Trends
# MAGIC
# MAGIC **Jira:** [JP-13 – Build Table: Aggregated Job Market Trends in Gold Layer](https://yateed1437.atlassian.net/browse/JP-13)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By** | Yateesh Chandra |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-13) |
# MAGIC | **Load Strategy** | Full refresh (INSERT OVERWRITE) |
# MAGIC | **Source** | ultra_jobsintel.silver.fact_jobs (current SCD2 versions) |
# MAGIC | **Target** | ultra_jobsintel.gold.agg_job_market_trends |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Created Initial Version |

# COMMAND ----------

# DBTITLE 1,Validate
# Invariant: every group must satisfy ACTIVE_JOBS + CLOSED_JOBS = TOTAL_JOBS.
broken = (
    spark.table(target_table)
    .filter(col("ACTIVE_JOBS") + col("CLOSED_JOBS") != col("TOTAL_JOBS"))
    .count()
)
print(f"groups where ACTIVE + CLOSED != TOTAL: {broken}")

display(spark.table(target_table).orderBy(desc("YEAR"), desc("MONTH"), desc("TOTAL_JOBS")).limit(10))
