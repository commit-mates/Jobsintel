# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_Unstop_Jobs
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Creating the Table : silver.unstop_jobs |

# COMMAND ----------

# DBTITLE 1,Create Silver Unstop Jobs Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.unstop_jobs (
        JOB_ID BIGINT COMMENT 'Unique identifier assigned to each job posting',
        JOB_TITLE STRING COMMENT 'Title or designation of the job',
        DESCRIPTION STRING COMMENT 'Detailed description of the job responsibilities, requirements, and role expectations',
        WORK_MODE STRING COMMENT 'Working mode of the job, such as In-Office or Remote',
        ORGANIZATION_ID BIGINT COMMENT 'Unique identifier of the organization offering the job',
        ORGANIZATION_NAME STRING COMMENT 'Name of the organization offering the job',
        CANDIDATE_REQ ARRAY<STRUCT<id: INT, name: STRING>> COMMENT 'List of candidate filters such as education or year of study required for the job',
        JOB_SKILLS ARRAY<STRUCT<id: INT, skill: STRING>> COMMENT 'List of skills required for the job',
        JOB_TYPE STRING COMMENT 'Timing or engagement type of the job, such as Full-Time or Part-Time',
        START_REGN_DT DATE COMMENT 'Date on which registration for the job opens',
        END_REGN_DT DATE COMMENT 'Date until which registration for the job remains open',
        REGN_STATUS STRING COMMENT 'Current registration status of the job posting',
        NUM_OF_OPENINGS BIGINT COMMENT 'Total number of vacancies available for the job position',
        LAST_UPDATED_AT TIMESTAMP COMMENT 'Timestamp when the job posting was last updated at source',
        MIN_SALARY BIGINT COMMENT 'Minimum salary offered for the job position',
        MAX_SALARY BIGINT COMMENT 'Maximum salary offered for the job position',
        IS_SALARY_VISIBLE BOOLEAN COMMENT 'Flag indicating whether the salary is displayed on the job posting',
        SALARY_PERIOD STRING COMMENT 'Period or frequency at which the salary is paid, such as Monthly',
        NUM_OF_REGNS BIGINT COMMENT 'Total number of registrations or applications received for the job',
        VIEWS_COUNT BIGINT COMMENT 'Total number of views the job posting has received',
        APPLICATION_URL STRING COMMENT 'URL of the job posting on the source platform',
        MIN_EXPERIENCE BIGINT COMMENT 'Minimum years of professional experience required for the job',
        MAX_EXPERIENCE BIGINT COMMENT 'Maximum years of professional experience expected or accepted for the job',
        LOCATION_ID BIGINT COMMENT 'Unique identifier of the job location; defaulted to Pan India or Remote based on work mode',
        LOCATION_NAME STRING COMMENT 'City name of the job location; defaulted to Pan India or Remote based on work mode',
        STATE STRING COMMENT 'State of the job location',
        COUNTRY STRING COMMENT 'Country of the job location',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
