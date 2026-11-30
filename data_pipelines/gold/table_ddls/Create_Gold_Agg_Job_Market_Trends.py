# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Job_Market_Trends
# MAGIC
# MAGIC **Jira:** [JP-13 – Build Table: Aggregated Job Market Trends in Gold Layer](https://yateed1437.atlassian.net/browse/JP-13)
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_job_market_trends |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Job_Market_Trends Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_job_market_trends (
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        SOURCE_TYPE INT COMMENT 'Source portal (maps to silver.dim_source.SOURCE_ID)',
        JOB_CATEGORY STRING COMMENT 'Job category; Uncategorized when the portal does not provide one',
        TOTAL_JOBS BIGINT COMMENT 'Job postings in the group (current SCD2 versions)',
        ACTIVE_JOBS BIGINT COMMENT 'Postings not yet expired (EXPIRE_DT null or in the future)',
        CLOSED_JOBS BIGINT COMMENT 'Postings already expired',
        REMOTE_JOBS BIGINT COMMENT 'Postings whose work mode contains remote',
        AVERAGE_SALARY FLOAT COMMENT 'Average annual-INR salary over postings with a disclosed paid salary',
        TOTAL_OPENINGS BIGINT COMMENT 'Sum of openings across postings in the group',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
