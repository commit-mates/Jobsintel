# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_Dim_Job_Skill
# MAGIC
# MAGIC **Jira:** [JP-9 – Build Table: Skill Dimension in Silver Layer](https://yateed1437.atlassian.net/browse/JP-9)
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra  | Creating the Table : silver.dim_job_skill |

# COMMAND ----------

# DBTITLE 1,Create Silver Dim_Job_Skill Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.dim_job_skill (
        SKILL_KEY BIGINT COMMENT 'Surrogate key: xxhash64 of source_id|job_id|skill_name - deterministic across loads',
        JOB_ID STRING COMMENT 'Native job ID from the source portal',
        SOURCE_ID INT COMMENT 'Origin portal (maps to silver.dim_source.SOURCE_ID)',
        SKILL_NAME STRING COMMENT 'Standardised technical skill captured from skill arrays (bridge/dimension table, SCD Type 1)',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
