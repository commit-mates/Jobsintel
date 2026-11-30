# Databricks notebook source
# DBTITLE 1,Create Silver Table: fact_jobs (DDL)
# MAGIC %md
# MAGIC # Create Silver Table: fact_jobs
# MAGIC
# MAGIC DDL for SCD Type 2 job fact table combining deduped, normalized jobs from all sources. Includes SCD2 technical columns (effective_start_date, effective_end_date), surrogate key, and mappings for missing fields.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Fact table SCD2 and assumptions
# MAGIC %md
# MAGIC -- Columns may differ by source, mapping/bridging in ETL (see Load notebook for logic).
# MAGIC -- Assumptions/notes: 
# MAGIC -- * job_id is not globally unique, SCD2 applied by job_id+company_sk+site_profile_sk
# MAGIC -- * company_sk and site_profile_sk are FKs to dims
# MAGIC -- * job_category may be missing for some sources, derive/null
# MAGIC -- * location will be normalized to site_profile table and string
# MAGIC -- * skills array comes from job_skill bridge table (created in silver earlier)
# MAGIC -- * All date/datetime fields timezone-naive (UTC expected)
# MAGIC -- * SCD2: is_current = true for current record, false for historical; effective_end_date null means current
# MAGIC -- * Surrogate keys (sk) for joins in gold layer
# MAGIC

# COMMAND ----------

# DBTITLE 1,Create Silver Fact_Jobs Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.fact_jobs (
        JOB_KEY BIGINT COMMENT 'Version surrogate key: xxhash64 of SOURCE_ID|JOB_ID|tracked attributes - one value per SCD2 version',
        SOURCE_ID INT COMMENT 'Origin portal (maps to silver.dim_source.SOURCE_ID); business key together with JOB_ID',
        JOB_ID STRING COMMENT 'Native job ID from the source portal',
        COMPANY_KEY STRING COMMENT 'FK to silver.dim_company.COMPANY_KEY (MD5 of normalised company name)',
        LOCATION_KEY STRING COMMENT 'FK to silver.site_profile.LOCATION_KEY (MD5 of normalised city|state|country or raw location text)',
        JOB_TITLE STRING COMMENT 'Job title',
        JOB_TYPE STRING COMMENT 'Employment type (full-time, internship, ...)',
        JOB_CATEGORY STRING COMMENT 'Job category (only apna provides it today - NULL for other portals)',
        WORK_MODE STRING COMMENT 'Remote / On-site / Hybrid',
        JOB_STATUS STRING COMMENT 'Posting status where the portal provides one (jobcliff JOB_STATUS, unstop REGN_STATUS)',
        POSTED_DT TIMESTAMP COMMENT 'Date the job was posted (source column mapped per portal)',
        EXPIRE_DT TIMESTAMP COMMENT 'Date the job posting expires',
        MIN_SALARY DOUBLE COMMENT 'Minimum salary as reported by the source',
        MAX_SALARY DOUBLE COMMENT 'Maximum salary as reported by the source',
        SALARY_UNIT STRING COMMENT 'Salary unit/period as reported by the source (e.g. /Month)',
        MIN_EXPERIENCE DOUBLE COMMENT 'Minimum experience required, in years',
        MAX_EXPERIENCE DOUBLE COMMENT 'Maximum experience required, in years',
        NUM_OF_OPENINGS BIGINT COMMENT 'Number of openings',
        JOB_URL STRING COMMENT 'Link to the posting on the source portal',
        SKILLS ARRAY<STRING> COMMENT 'Skills required (from the portals that provide a skills array - see dim_job_skill for the full bridge)',
        IS_CURRENT BOOLEAN COMMENT 'SCD2: TRUE for the current version of the business key, FALSE for history',
        EFFECTIVE_START_TS TIMESTAMP COMMENT 'SCD2: when this version became effective (load timestamp)',
        EFFECTIVE_END_TS TIMESTAMP COMMENT 'SCD2: when this version was superseded; NULL means still current',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
