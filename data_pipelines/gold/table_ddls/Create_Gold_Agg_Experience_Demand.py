# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Experience_Demand
# MAGIC
# MAGIC **Jira:** [JP-18 – Build Table: Aggregated Experience Demand in Gold Layer](https://yateed1437.atlassian.net/browse/JP-18)
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_experience_demand |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Experience_Demand Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_experience_demand (
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        JOB_CATEGORY STRING COMMENT 'Job category; Uncategorized when the portal does not provide one',
        EXPERIENCE_BUCKET STRING COMMENT 'Fresher 0-1 / Junior 2-3 / Mid-Level 4-6 / Senior 7-10 / Expert 10+ years (by MIN_EXPERIENCE); Not Disclosed when absent',
        TOTAL_JOBS BIGINT COMMENT 'Job postings in the group (current SCD2 versions)',
        TOTAL_OPENINGS BIGINT COMMENT 'Sum of openings across postings in the group',
        AVERAGE_SALARY DECIMAL(18,2) COMMENT 'Average annual-INR salary over postings with a disclosed paid salary',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
