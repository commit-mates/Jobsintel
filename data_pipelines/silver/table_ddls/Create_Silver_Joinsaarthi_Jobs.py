# Databricks notebook source
# MAGIC %md
# MAGIC ## Create_Silver_JoinSaarthi_Jobs
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Creating the Table : silver.joinsaarthi_jobs |

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.joinsaarthi_jobs (
        JOB_ID STRING COMMENT 'Unique identifier assigned to each job posting',
        JOB_TITLE STRING COMMENT 'Title or designation of the job',
        DESCRIPTION STRING COMMENT 'Detailed description of the job responsibilities, requirements, and role expectations',
        JOB_TYPE STRING COMMENT 'Type of employment, such as Full-Time, Part-Time, Internship',
        ELIGIBILITY_CRITERIA STRING COMMENT 'Eligibility requirements for applicants, including educational qualifications, skills, certifications, and other conditions',
        ORGANIZATION_ID STRING COMMENT 'Unique identifier of the organization or company posting the job',
        ORGANIZATION_NAME STRING COMMENT 'Name of the organization or company offering the job',
        ABOUT_ORGANIZATION STRING COMMENT 'Overview and background information about the organization',
        COMPANY_ADDR STRING COMMENT 'Location or registered address of the organization or job location',
        CREATE_DT DATE COMMENT 'Date on which the job posting was originally created or published',
        EXPIRE_DT DATE COMMENT 'Expiry date until which the job posting remains active and open for applications',
        NUM_OF_OPENINGS BIGINT COMMENT 'Total number of vacancies available for the job position',
        MIN_SALARY FLOAT COMMENT 'Minimum salary offered for the job position',
        MAX_SALARY FLOAT COMMENT 'Maximum salary offered for the job position',
        MIN_EXP INT COMMENT 'Minimum years of professional experience required for the job',
        MAX_EXP INT COMMENT 'Maximum years of professional experience expected or accepted for the job',
        TOTAL_APPLICATIONS INT COMMENT 'Total number of applications received for the job posting',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
