# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_Dim_Company
# MAGIC
# MAGIC **Jira:** [JP-27 – Build Table: Company Dimension in Silver Layer](https://yateed1437.atlassian.net/browse/JP-27)
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra  | Creating the Table : silver.dim_company |

# COMMAND ----------

# DBTITLE 1,Create Silver Dim_Company Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.dim_company (
        COMPANY_KEY STRING COMMENT 'Surrogate key: MD5 hash of the normalised company name (lower-case, trimmed)',
        SOURCE_ID INT COMMENT 'Origin portal (maps to silver.dim_source.SOURCE_ID)',
        COMPANY_ID STRING COMMENT 'Native company/organisation ID from the source portal',
        COMPANY_NAME STRING COMMENT 'Cleaned company name',
        INDUSTRY STRING COMMENT 'Standardised industry category (placeholder - not yet available from source data)',
        COMPANY_TYPE STRING COMMENT 'Services, Manufacturing, Startup, etc. (placeholder - not yet available from source data)',
        WEBSITE STRING COMMENT 'Official website URL (placeholder - not yet available from source data)',
        EMPLOYEE_COUNT_RANGE STRING COMMENT 'Company size range, e.g. 0-20, 1000+ (from ORG_SIZE where the source provides it)',
        UPDATED_AT TIMESTAMP COMMENT 'Last refresh timestamp carried from the source record',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
