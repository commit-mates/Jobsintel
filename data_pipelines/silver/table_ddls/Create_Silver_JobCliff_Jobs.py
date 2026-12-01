# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_JobCliff_Jobs
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Creating the Table : silver.jobcliff_jobs |

# COMMAND ----------

# DBTITLE 1,Create Silver JobCliff Jobs Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.jobcliff_jobs (
        JOB_ID BIGINT COMMENT 'Unique identifier assigned to each job posting',
        JOB_TITLE STRING COMMENT 'Title or designation of the job',
        DESCRIPTION STRING COMMENT 'Detailed description of the job responsibilities, requirements, and role expectations',
        JOB_TYPE STRING COMMENT 'Type of employment, such as Full-Time, Part-Time, Internship',
        ORGANIZATION_NAME STRING COMMENT 'Name of the organization or company offering the job',
        ORGANIZATION_CITY STRING COMMENT 'City where the organization is located',
        ORGANIZATION_DESC STRING COMMENT 'Overview and background information about the organization',
        ORG_SIZE STRING COMMENT 'Size of the organization in terms of number of employees',
        EMPLOYER_ID BIGINT COMMENT 'Unique identifier of the employer or contact person who posted the job',
        MOBILE_NUMBER_1 BIGINT COMMENT 'Primary mobile number of the employer contact',
        MOBILE_NUMBER_2 BIGINT COMMENT 'Alternate mobile number of the employer contact',
        EMPLOYER_ADDR STRING COMMENT 'Location or registered address of the employer contact',
        EMPLOYER_DESIGNATION STRING COMMENT 'Designation of the employer contact person',
        EMPLOYER_REGD_DT TIMESTAMP COMMENT 'Timestamp when the employer contact was originally registered',
        APPLIED_PROMO_CD STRING COMMENT 'Promo code applied to the job posting',
        PAYMENT_AMOUNT FLOAT COMMENT 'Amount paid for the job posting',
        PAYMENT_ID STRING COMMENT 'Identifier of the payment transaction for the job posting',
        PAYMENT_STATUS STRING COMMENT 'Status of the payment for the job posting',
        SUB_EXP_DT TIMESTAMP COMMENT 'Expiry timestamp of the subscription associated with the job posting',
        PROFILE_UPDATE_DT TIMESTAMP COMMENT 'Timestamp when the employer profile was last updated',
        ADDR_CITY STRING COMMENT 'City of the job location',
        ADDR_COUNTRY STRING COMMENT 'Country of the job location',
        ADDR_STATE STRING COMMENT 'State of the job location',
        ADDR_LATITUDE FLOAT COMMENT 'Latitude coordinate of the job location',
        ADDR_LONGITUDE FLOAT COMMENT 'Longitude coordinate of the job location',
        JOB_POSTED_DT DATE COMMENT 'Date on which the job posting was originally created or published',
        EXPIRE_DT DATE COMMENT 'Expiry date until which the job posting remains active and open for applications',
        JOB_DURATION STRING COMMENT 'Duration of the job engagement',
        LAST_UPDATED_AT TIMESTAMP COMMENT 'Timestamp when the job posting was last updated at source',
        NUM_OF_OPENINGS BIGINT COMMENT 'Total number of vacancies available for the job position',
        WORK_MODE STRING COMMENT 'Working mode of the job, such as Onsite, Remote, Hybrid',
        LOCATION STRING COMMENT 'Working location required for the job',
        AVAILABILITY STRING COMMENT 'Availability schedule expected for the job',
        JOB_STATUS STRING COMMENT 'Current status of the job posting',
        ELIGIBILITY STRING COMMENT 'Eligibility requirements for applicants to the job',
        MIN_EXPERIENCE BIGINT COMMENT 'Minimum years of professional experience required for the job',
        MAX_EXPERIENCE BIGINT COMMENT 'Maximum years of professional experience expected or accepted for the job',
        MIN_SALARY FLOAT COMMENT 'Minimum monthly salary offered for the job position, derived from salary_range',
        MAX_SALARY FLOAT COMMENT 'Maximum monthly salary offered for the job position, derived from salary_range',
        JOB_PERKS ARRAY<MAP<STRING, STRING>> COMMENT 'List of perks offered along with the job',
        JOB_SKILLS ARRAY<MAP<STRING, STRING>> COMMENT 'List of skills required for the job',
        JOB_CERTIFICATES ARRAY<MAP<STRING, STRING>> COMMENT 'List of certificates required for the job',
        JOB_URL STRING COMMENT 'URL of the job posting on the source platform',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
