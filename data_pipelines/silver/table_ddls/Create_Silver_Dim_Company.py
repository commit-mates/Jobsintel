# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_Dim_Company
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Creating the Table : silver.dim_company |
# MAGIC | December 1st 2026 | Sahithi Gudivada  | Added COMPANY_DESC, COMPANY_FOUNDED_IN, COMPANY_FOLLOWERS_COUNT, DEPARTMENT_ID/NAME, CATEGORY_ID/NAME, LOCATION_KEY (maps to site_profile)|

# COMMAND ----------

# DBTITLE 1,Create Silver Dim_Company Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.dim_company (
        COMPANY_KEY STRING COMMENT 'Surrogate key: MD5 hash of the normalised company name (lower-case, trimmed)',
        SOURCE_ID INT COMMENT 'Origin portal (maps to silver.dim_source.SOURCE_ID)',
        COMPANY_ID STRING COMMENT 'Native company/organisation ID from the source portal',
        COMPANY_NAME STRING COMMENT 'Cleaned company name',
        COMPANY_TYPE STRING COMMENT 'Services, Manufacturing, Startup, etc. (placeholder - not yet available from source data)',
        WEBSITE STRING COMMENT 'Official website URL (placeholder - not yet available from source data)',
        EMPLOYEE_COUNT_RANGE STRING COMMENT 'Company size range, e.g. 0-20, 1000+ (from ORG_SIZE where the source provides it)',
        COMPANY_DESC STRING COMMENT 'About/description of the company (ABOUT_ORGANIZATION / ORGANIZATION_DESC where the source provides it)',
        COMPANY_FOUNDED_IN INT COMMENT 'Year the company was founded (Cutshort ORGANIZATION_FOUNDED_YEAR)',
        COMPANY_FOLLOWERS_COUNT INT COMMENT 'Follower count of the company on the portal (Cutshort ORG_FOLLOWERS_COUNT)',
        DEPARTMENT_ID STRING COMMENT 'Department the company hires for (Apna; job-level attribute, first non-null value per company)',
        DEPARTMENT_NAME STRING COMMENT 'Department name (Apna; job-level attribute, first non-null value per company)',
        CATEGORY_ID STRING COMMENT 'Job category ID the company hires under (Apna; job-level attribute, first non-null value per company)',
        CATEGORY_NAME STRING COMMENT 'Job category name (Apna JOB_CATEGORY; job-level attribute, first non-null value per company)',
        LOCATION_KEY STRING COMMENT 'Company location, maps to silver.site_profile.LOCATION_KEY (MD5 of city|state|country, or of the raw location text)',
        UPDATED_AT TIMESTAMP COMMENT 'Last refresh timestamp carried from the source record',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
