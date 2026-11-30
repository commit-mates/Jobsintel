# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Company_Hiring
# MAGIC
# MAGIC **Jira:** [JP-17 – Build Table: Aggregated Company Hiring in Gold Layer](https://yateed1437.atlassian.net/browse/JP-17)
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_company_hiring |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Company_Hiring Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_company_hiring (
        COMPANY_KEY BIGINT COMMENT 'xxhash64 of silver.dim_company.COMPANY_KEY - the Silver key is a STRING md5, hashed to a BIGINT per this story schema',
        COMPANY_NAME STRING COMMENT 'Company name from silver.dim_company; Unknown when the fact row no longer matches a dimension row',
        INDUSTRY STRING COMMENT 'Uncategorized - industry is not yet available in the Silver layer',
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        TOTAL_JOBS BIGINT COMMENT 'Job postings in the group (current SCD2 versions)',
        TOTAL_OPENINGS BIGINT COMMENT 'Sum of openings across postings in the group',
        AVERAGE_SALARY DECIMAL(18,2) COMMENT 'Average annual-INR salary over postings with a disclosed paid salary',
        REMOTE_JOBS BIGINT COMMENT 'Postings whose work mode contains remote',
        INTERNSHIP_JOBS BIGINT COMMENT 'Postings whose job type contains internship',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
