# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Skill_Demand
# MAGIC
# MAGIC **Jira:** [JP-14 – Build Table: Aggregated Skill Demand in Gold Layer](https://yateed1437.atlassian.net/browse/JP-14)
# MAGIC
# MAGIC Note: the Jira story does not name the table; agg_skill_demand follows the repo naming convention.
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_skill_demand |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Skill_Demand Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_skill_demand (
        SKILL_KEY BIGINT COMMENT 'xxhash64 of the lower-trimmed skill name - one value PER SKILL (differs from silver.dim_job_skill.SKILL_KEY which is per posting)',
        SKILL_NAME STRING COMMENT 'Standardised technical skill',
        SKILL_CATEGORY STRING COMMENT 'Placeholder - skills taxonomy not yet available in the pipeline',
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        TOTAL_JOB_POSTINGS BIGINT COMMENT 'Distinct postings (SOURCE_ID + JOB_ID) requiring the skill in the month',
        TOTAL_OPENINGS BIGINT COMMENT 'Sum of openings of those postings',
        AVERAGE_SALARY DECIMAL(18,2) COMMENT 'Average annual-INR salary over postings with a disclosed paid salary',
        REMOTE_JOB_COUNT BIGINT COMMENT 'Postings whose work mode contains remote',
        SKILL_DEMAND_RANK INT COMMENT 'Dense rank of the skill by postings within the year+month (1 = most in demand)',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
