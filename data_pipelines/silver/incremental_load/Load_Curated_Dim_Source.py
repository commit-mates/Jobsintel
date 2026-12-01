# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Load_Silver_Dim_Source
# MAGIC %md
# MAGIC ## Load_Silver_Dim_Source
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Upsert               |
# MAGIC | **Source**            | Manual seed values (JP-8) |
# MAGIC | **Target**            | ultra_jobsintel.silver.dim_source |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Created Initial Version (moved source types out of adhoc/on-demand into silver, JP-8) |

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

# COMMAND ----------

# DBTITLE 1,Initialize Target and Seed Dataframe
target_table = "ultra_jobsintel.silver.dim_source"
source_values = [
    (1, "Apna",          True, datetime(2026, 5, 30), datetime(2026, 5, 30)),
    (2, "Freshersworld", True, datetime(2026, 6, 3), datetime(2026, 6, 3)),
    (3, "Jobcliff",      True, datetime(2026, 8, 5), datetime(2026, 8, 5)),
    (4, "Unstop",        True, datetime(2026, 8, 8), datetime(2026, 8, 8)),
    (5, "Joinsaarthi",   True, datetime(2026, 8, 14), datetime(2026, 8, 14)),
    (6, "Cutshort",      True, datetime(2026, 8, 15), datetime(2026, 8, 15))
]

schema = StructType(
        [
            StructField("SOURCE_ID",     IntegerType(),  False),
            StructField("SOURCE_TYPE",    StringType(),   False),
            StructField("IS_ACTIVE",      BooleanType(),  False),
            StructField("BD_CREATE_DT",   DateType(),     False),
            StructField("BD_UPDATE_DT",   DateType(),     False),
        ]
)

# COMMAND ----------

# DBTITLE 1,Creating a Dataframe
dim_source_df = spark.createDataFrame(source_values, schema)

# COMMAND ----------

# DBTITLE 1,Appending the Data into tables
dim_source_df.write.mode("append").saveAsTable("ultra_jobsintel.silver.dim_source")
