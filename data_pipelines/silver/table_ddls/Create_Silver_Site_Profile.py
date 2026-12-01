# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_Site_Profile
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Creating the Table : silver.site_profile |
# MAGIC | December 1st 2026 | Sahithi Gudivada  | Added LATITUDE / LONGITUDE and PINCODE columns|

# COMMAND ----------

# DBTITLE 1,Create Silver Site_Profile Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.site_profile (
        LOCATION_KEY STRING COMMENT 'Surrogate key: MD5 of the normalised city|state|country, or of the raw location text when no structured parts exist',
        CITY STRING COMMENT 'City where the job is located',
        STATE STRING COMMENT 'State where the job is located',
        COUNTRY STRING COMMENT 'Country where the job is located',
        LOCATION_NAME STRING COMMENT 'Raw location text as captured from the source portal',
        LATITUDE DOUBLE COMMENT 'Latitude of the location, from portals that provide geo-coordinates (Apna, Jobcliff)',
        LONGITUDE DOUBLE COMMENT 'Longitude of the location, from portals that provide geo-coordinates (Apna, Jobcliff)',
        PINCODE STRING COMMENT '6-digit Indian PIN code: from the source PINCODE column (Apna), the postalCode address field (Freshersworld), or extracted from the raw location text after a comma (e.g. Jobcliff)',
        SOURCE_ID INT COMMENT 'Portal that first reported this location (maps to silver.dim_source.SOURCE_ID)',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
