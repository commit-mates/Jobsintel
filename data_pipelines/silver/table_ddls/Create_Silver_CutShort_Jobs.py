# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Create_Silver_Cutshort_Jobs
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 6th 2026| Sahithi Gudivada  | Creating the Table : silver.cutshort_jobs |

# COMMAND ----------

spark.sql("""
    CREATE TABLE ultra_jobsintel.silver.cutshort_jobs (
        JOB_ID STRING COMMENT 'Unique identifier for the job',
        JOB_TITLE STRING COMMENT 'Job title',
        DESCRIPTION STRING COMMENT 'Job description',
        JOB_TYPE STRING COMMENT 'Job Type',
        COMPANY_ID STRING COMMENT 'Unique identifier for the company',
        ORGANIZATION_NAME STRING COMMENT 'Company name',
        ABOUT_ORGANIZATION STRING COMMENT 'About the company',
        ORG_FOLLOWERS_COUNT INT COMMENT 'Number of followers',
        ORGANIZATION_FOUNDED_YEAR INT COMMENT 'Year the company was founded',
        ORG_SIZE STRING COMMENT 'Company size',
        POSTED_DT TIMESTAMP COMMENT 'Date the job was posted',
        VALID_TILL_DT TIMESTAMP COMMENT 'Date the job is valid till',
        IS_HIRING_FOR_CLIENT BOOLEAN COMMENT 'Whether the company is hiring for a client',
        CLIENT_NAME STRING COMMENT 'Name of the client',
        LOCATION STRING COMMENT 'Job location',
        EMPLOYMENT_TYPE ARRAY<STRING> COMMENT 'Employment Type',
        REMOTE_TYPE STRING COMMENT 'Remote Type',
        MAX_EXPERIENCE_YEARS DOUBLE COMMENT 'Maximum experience in years',
        MIN_EXPERIENCE_YEARS DOUBLE COMMENT 'Minimum experience in years',
        SALARY_UNIT STRING COMMENT 'Salary Unit',
        MIN_SALARY DECIMAL(20,2) COMMENT 'Minimum Salary',
        MAX_SALARY DECIMAL(20,2) COMMENT 'Maximum Salary',
        JOB_SKILLS ARRAY<STRING COLLATE UTF8_BINARY> COMMENT 'Job Skills',
        JOB_URL STRING COMMENT 'Job URL',
        JOB_SKILLS_CD MAP<STRING COLLATE UTF8_BINARY, STRING COLLATE UTF8_BINARY> COMMENT 'Job Skills with Codes',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Date the record was created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Date the record was updated'
    )
    USING delta
""")
