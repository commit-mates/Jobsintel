# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Salary_Trends
# MAGIC
# MAGIC **Jira:** [JP-15 – Build Table: Aggregated Salary Trends in Gold Layer](https://yateed1437.atlassian.net/browse/JP-15)
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_salary_trends |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Salary_Trends Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_salary_trends (
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        JOB_ROLE_KEY BIGINT COMMENT 'xxhash64 of the normalised job title - no role dimension exists in Silver yet',
        EXPERIENCE_BUCKET STRING COMMENT 'Fresher 0-1 / Junior 2-3 / Mid-Level 4-6 / Senior 7-10 / Expert 10+ years (by MIN_EXPERIENCE); Not Disclosed when absent',
        LOCATION_KEY BIGINT COMMENT 'xxhash64 of silver.site_profile.LOCATION_KEY (the Silver key is a STRING hash; hashed to a BIGINT per this story schema)',
        TOTAL_JOBS BIGINT COMMENT 'All postings in the group, including unpaid and undisclosed ones',
        MIN_SALARY DECIMAL(18,2) COMMENT 'Minimum annual-INR salary over paid, disclosed postings only',
        MAX_SALARY DECIMAL(18,2) COMMENT 'Maximum annual-INR salary over paid, disclosed postings only',
        AVERAGE_SALARY DECIMAL(18,2) COMMENT 'Average annual-INR salary over paid, disclosed postings only',
        MEDIAN_SALARY DECIMAL(18,2) COMMENT 'Median annual-INR salary over paid, disclosed postings only',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")

# Salary is normalised to annual INR in the load notebook; unpaid internships and
# undisclosed salaries are excluded from the salary statistics (per JP-15 acceptance criteria)
# but still counted in TOTAL_JOBS.
