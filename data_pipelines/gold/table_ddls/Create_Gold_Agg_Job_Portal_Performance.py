# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Job_Portal_Performance
# MAGIC
# MAGIC **Jira:** [JP-19 – Build Table: Aggregated Job Portal Performance in Gold Layer](https://yateed1437.atlassian.net/browse/JP-19)
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_job_portal_performance |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Job_Portal_Performance Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_job_portal_performance (
        SOURCE_NAME STRING COMMENT 'Portal name from silver.dim_source.SOURCE_TYPE',
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        TOTAL_JOBS BIGINT COMMENT 'Job postings in the group (current SCD2 versions)',
        ACTIVE_JOBS BIGINT COMMENT 'Postings not yet expired (EXPIRE_DT null or in the future)',
        TOTAL_JOBS_WITH_SALARY BIGINT COMMENT 'Postings with a disclosed paid salary (annual-INR normalised)',
        REMOTE_JOBS BIGINT COMMENT 'Postings whose work mode contains remote',
        TOTAL_OPENINGS BIGINT COMMENT 'Sum of openings across postings in the group',
        AVERAGE_SALARY DECIMAL(18,2) COMMENT 'Average annual-INR salary over postings with a disclosed paid salary',
        RECORDS_WITH_DESCRIPTION BIGINT COMMENT 'Postings whose curated source row still carries a non-blank description',
        RECORDS_WITH_SKILLS BIGINT COMMENT 'Postings with a non-empty SKILLS array',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
