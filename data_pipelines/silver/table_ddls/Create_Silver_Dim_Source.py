# Databricks notebook source
# DBTITLE 1,Create_Silver_Dim_Source
# MAGIC %md
# MAGIC ## Create_Silver_Dim_Source
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Creating the Table : silver.dim_source (JP-8) |

# COMMAND ----------

# DBTITLE 1,Create Table
spark.sql("""
        CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.dim_source (
            SOURCE_ID INT COMMENT 'Source identifier',
            SOURCE_TYPE STRING COMMENT 'Name of the source',
            IS_ACTIVE BOOLEAN COMMENT 'Check the status of the source',
            BD_CREATE_DT DATE COMMENT 'Date loaded',
            BD_UPDATE_DT DATE COMMENT 'Date updated'
        )
        USING DELTA
    """)

# COMMAND ----------


