# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Create_Silver_Dim_Date
# MAGIC
# MAGIC **Jira:** [JP-10 – Build Table: Date Dimension in Silver Layer](https://yateed1437.atlassian.net/browse/JP-10)
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Yateesh Chandra  | Creating the Table : silver.dim_date |

# COMMAND ----------

# DBTITLE 1,Create Silver Dim_Date Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.dim_date (
        DATE_KEY INT COMMENT 'Surrogate date key in yyyymmdd format, e.g. 20261106',
        FULL_DATE DATE COMMENT 'Calendar date',
        DAY_OF_WEEK STRING COMMENT 'Day name of the week, e.g. Monday',
        MONTH INT COMMENT 'Month number (1-12)',
        MONTH_NAME STRING COMMENT 'Month name, e.g. November',
        QUARTER INT COMMENT 'Calendar quarter (1-4)',
        YEAR INT COMMENT 'Calendar year',
        IS_WEEKEND BOOLEAN COMMENT 'TRUE when the date falls on a Saturday or Sunday',
        BD_CREATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was initially created',
        BD_UPDATE_DT_TM TIMESTAMP COMMENT 'Timestamp when the record was last updated'
    )
    USING DELTA
""")
