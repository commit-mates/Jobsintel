# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,DDL_Dim_Source
# MAGIC %md
# MAGIC # DDL — Silver dim_source
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------------------|
# MAGIC | **Created By**        | Sahithi Gudivada                  |
# MAGIC | **Business Logic By** | Yateesh Chandra                  |
# MAGIC | **Target Table**             | ultra_jobsintel.silver.dim_source |

# COMMAND ----------

# DBTITLE 1,Create dim_source Table
spark.sql("""
    CREATE TABLE IF NOT EXISTS ultra_jobsintel.silver.dim_source (
        SOURCE_ID     INT     NOT NULL COMMENT 'Surrogate key of the source dimension',
        SOURCE_TYPE   STRING  NOT NULL COMMENT 'Name of the job-portal source (e.g. Apna, Cutshort)',
        IS_ACTIVE     BOOLEAN NOT NULL COMMENT 'Whether the source is active for ingestion',
        BD_CREATE_DT  DATE    NOT NULL COMMENT 'Business date the source was created',
        BD_UPDATE_DT  DATE    NOT NULL COMMENT 'Business date the source was last updated'
)
USING DELTA
COMMENT 'Silver dimension of job-portal source types (JP-8)'
""")
