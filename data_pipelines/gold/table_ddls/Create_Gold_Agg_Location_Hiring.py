# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Gold_Agg_Location_Hiring
# MAGIC
# MAGIC **Jira:** [JP-16 – Build Table: Aggregated Location Hiring in Gold Layer](https://yateed1437.atlassian.net/browse/JP-16)
# MAGIC
# MAGIC | Date | Modified By | Change Log |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra | Creating the Table : gold.agg_location_hiring |

# COMMAND ----------

# DBTITLE 1,Create Gold Agg_Location_Hiring Table
spark.sql("CREATE SCHEMA IF NOT EXISTS ultra_jobsintel.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.gold.agg_location_hiring (
        CITY STRING COMMENT 'City from silver.site_profile; Unknown when not resolvable',
        STATE STRING COMMENT 'State from silver.site_profile; Unknown when not resolvable',
        COUNTRY STRING COMMENT 'Country from silver.site_profile; Unknown when not resolvable',
        YEAR INT COMMENT 'Calendar year of the job posting (from POSTED_DT)',
        MONTH INT COMMENT 'Calendar month of the job posting (from POSTED_DT)',
        TOTAL_JOBS BIGINT COMMENT 'Job postings in the group (current SCD2 versions)',
        TOTAL_OPENINGS BIGINT COMMENT 'Sum of openings across postings in the group',
        AVERAGE_SALARY DECIMAL(18,2) COMMENT 'Average annual-INR salary over postings with a disclosed paid salary',
        REMOTE_JOBS BIGINT COMMENT 'Postings whose work mode contains remote',
        ONSITE_JOBS BIGINT COMMENT 'Postings with a known work mode that is neither remote nor hybrid',
        HYBRID_JOBS BIGINT COMMENT 'Postings whose work mode contains hybrid',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
