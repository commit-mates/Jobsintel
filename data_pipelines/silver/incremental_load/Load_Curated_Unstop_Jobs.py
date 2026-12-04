# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Load_Silver_Unstop
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Upsert               |
# MAGIC | **Source**            | prod_jobsintel.bronze.raw_unstop_jobs            |
# MAGIC | **Target**            | prod_jobsintel.silver.unstop_jobs |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 23rd 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import json
import re

# COMMAND ----------

# DBTITLE 1,Define Struct Schema
location_schema = ArrayType(
    StructType([
        StructField("addressable_id", LongType(), True),
        StructField("addressable_type", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("id", LongType(), True),
        StructField("state", StringType(), True),
    ])
)

skill_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("skill", StringType(), True)
    ]), True
)

filter_schema = ArrayType(
    StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True)
    ]), True
)

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "prod_jobsintel.silver.unstop_jobs"
source_unstop_df = spark.table("prod_jobsintel.bronze.raw_unstop_jobs")
target_unstop_df = spark.table("prod_jobsintel.silver.unstop_jobs")
max_load_dt = target_unstop_df.select(max(col('BD_UPDATE_DT_TM'))).collect()[0][0]

# COMMAND ----------

print(max_load_dt)

# COMMAND ----------

# DBTITLE 1,Transform the raw Data
unstop_curated_df = source_unstop_df.select(
            get_json_object(col("PAYLOAD"), "$.id").cast("long").alias("JOB_ID"),
            get_json_object(col("PAYLOAD"), "$.title").alias("JOB_TITLE"),
            get_json_object(col("PAYLOAD"), "$.details").alias("DESCRIPTION"),
            get_json_object(col("PAYLOAD"), "$.jobDetail.type").alias("WORK_MODE"),
            get_json_object(col("PAYLOAD"), "$.organisation.id").cast("long").alias("ORGANIZATION_ID"),
            get_json_object(col("PAYLOAD"), "$.organisation.name").alias("ORGANIZATION_NAME"),
            explode_outer(from_json(get_json_object(col("PAYLOAD"), "$.locations"),location_schema)).alias("LOCATION_DETAILS"),
            from_json(
                get_json_object(col("PAYLOAD"), "$.filters"),
                filter_schema
            ).alias("CANDIDATE_REQ"),
            from_json(
                get_json_object(col("PAYLOAD"), "$.required_skills"),
                skill_schema
            ).alias("JOB_SKILLS"),
            get_json_object(col("PAYLOAD"), "$.jobDetail.timing").alias("JOB_TYPE"),
            get_json_object(col("PAYLOAD"), "$.regnRequirements.start_regn_dt").cast("date").alias("START_REGN_DT"),get_json_object(col("PAYLOAD"), "$.regnRequirements.end_regn_dt").cast("date").alias("END_REGN_DT"),
            get_json_object(col("PAYLOAD"), "$.regnRequirements.reg_status").alias("REGN_STATUS"),
            get_json_object(col("PAYLOAD"), "$.regn_open").cast("long").alias("NUM_OF_OPENINGS"),
            get_json_object(col("PAYLOAD"), "$.updated_at").cast("timestamp").alias("LAST_UPDATED_AT"),
            from_json(
                get_json_object(
                    get_json_object(
                        col("PAYLOAD"),
                        "$.regnRequirements.eligibility"
                    ),
                    "$.experience"
                ),
                ArrayType(StringType())
            ).alias("EXPERIENCE_ARRAY"),
            get_json_object(col("PAYLOAD"), "$.jobDetail.min_salary").cast("long").alias("MIN_SALARY"),
            get_json_object(col("PAYLOAD"), "$.jobDetail.max_salary").cast("long").alias("MAX_SALARY"),
            get_json_object(col("PAYLOAD"), "$.jobDetail.show_salary").cast("boolean").alias("IS_SALARY_VISIBLE"),
            get_json_object(col("PAYLOAD"), "$.jobDetail.pay_in").alias("SALARY_PERIOD"),
            get_json_object(col("PAYLOAD"), "$.registerCount").cast("long").alias("NUM_OF_REGNS"),
            get_json_object(col("PAYLOAD"), "$.viewsCount").cast("long").alias("VIEWS_COUNT"),
            get_json_object(col("PAYLOAD"), "$.seo_url").alias("APPLICATION_URL")
        ) \
        .withColumn("EXPERIENCE_YEARS",
            transform(
                col("EXPERIENCE_ARRAY"),
                lambda x: regexp_extract(x, r"(\d+)", 1)
            )) \
        .withColumn("MIN_EXPERIENCE",
            when(array_contains(col("EXPERIENCE_ARRAY"), "all"),lit(0)).when(
                col("EXPERIENCE_ARRAY").isNull() |
                (size(col("EXPERIENCE_ARRAY")) == 0),
                lit(None)
            ).otherwise(
                array_min(
                    filter(
                        col("EXPERIENCE_YEARS"),
                        lambda x: x.isNotNull()
                    )
                )
            )) \
        .withColumn("MAX_EXPERIENCE",
            when(
                array_contains(col("EXPERIENCE_ARRAY"), "all"),
                lit(20)
            ).when(
                col("EXPERIENCE_ARRAY").isNull() |
                (size(col("EXPERIENCE_ARRAY")) == 0),
                lit(None)
            ).otherwise(
                coalesce(
                    array_max(
                        filter(
                            col("EXPERIENCE_YEARS"),
                            lambda x: x.isNotNull()
                        )
                    ),
                    lit(None)
                )
            )) \
            .withColumn("LOCATION_ID", 
                coalesce(
                    col("LOCATION_DETAILS.id"),
                    when(col("WORK_MODE") == 'in_office', 1600000).otherwise(lit(1500000))
                )
            ) \
            .withColumn("LOCATION_NAME", 
                coalesce(
                    col("LOCATION_DETAILS.city"),
                    when(col("WORK_MODE") == 'in_office', lit("Pan India")).otherwise(lit("Remote"))
                )
            ) \
            .withColumn("STATE", col("LOCATION_DETAILS.state")) \
            .withColumn("COUNTRY", col("LOCATION_DETAILS.country")) \
            .withColumn("STATE", col("LOCATION_DETAILS.state")) \
            .withColumn("COUNTRY", col("LOCATION_DETAILS.country"))\
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp()) \
            .drop("LOCATION_DETAILS","EXPERIENCE_YEARS", "EXPERIENCE_ARRAY") \
            .withColumn("rnk", row_number().over(Window.partitionBy("JOB_ID").orderBy(col("LAST_UPDATED_AT").desc(), col("LOCATION_ID").desc()))) \
            .filter(col("rnk") == 1).drop("rnk")

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
unstop_curated_df \
    .mergeInto(
        target_table,
        unstop_curated_df.JOB_ID == col(f"{target_table}.JOB_ID")
    ) \
    .whenMatched(
        (unstop_curated_df.JOB_TITLE != col(f"{target_table}.JOB_TITLE"))
        | (unstop_curated_df.DESCRIPTION != col(f"{target_table}.DESCRIPTION"))
        | (unstop_curated_df.WORK_MODE != col(f"{target_table}.WORK_MODE"))
        | (unstop_curated_df.ORGANIZATION_ID != col(f"{target_table}.ORGANIZATION_ID"))
        | (unstop_curated_df.ORGANIZATION_NAME != col(f"{target_table}.ORGANIZATION_NAME"))
        | (to_json(unstop_curated_df.CANDIDATE_REQ) != to_json(col(f"{target_table}.CANDIDATE_REQ")))
        | (to_json(unstop_curated_df.JOB_SKILLS) != to_json(col(f"{target_table}.JOB_SKILLS")))
        | (unstop_curated_df.JOB_TYPE != col(f"{target_table}.JOB_TYPE"))
        | (unstop_curated_df.START_REGN_DT != col(f"{target_table}.START_REGN_DT"))
        | (unstop_curated_df.END_REGN_DT != col(f"{target_table}.END_REGN_DT"))
        | (unstop_curated_df.REGN_STATUS != col(f"{target_table}.REGN_STATUS"))
        | (unstop_curated_df.NUM_OF_OPENINGS != col(f"{target_table}.NUM_OF_OPENINGS"))
        | (unstop_curated_df.LAST_UPDATED_AT != col(f"{target_table}.LAST_UPDATED_AT"))
        | (unstop_curated_df.MIN_SALARY != col(f"{target_table}.MIN_SALARY"))
        | (unstop_curated_df.MAX_SALARY != col(f"{target_table}.MAX_SALARY"))
        | (unstop_curated_df.IS_SALARY_VISIBLE != col(f"{target_table}.IS_SALARY_VISIBLE"))
        | (unstop_curated_df.SALARY_PERIOD != col(f"{target_table}.SALARY_PERIOD"))
        | (unstop_curated_df.NUM_OF_REGNS != col(f"{target_table}.NUM_OF_REGNS"))
        | (unstop_curated_df.VIEWS_COUNT != col(f"{target_table}.VIEWS_COUNT"))
        | (unstop_curated_df.APPLICATION_URL != col(f"{target_table}.APPLICATION_URL"))
        | (unstop_curated_df.MIN_EXPERIENCE != col(f"{target_table}.MIN_EXPERIENCE"))
        | (unstop_curated_df.MAX_EXPERIENCE != col(f"{target_table}.MAX_EXPERIENCE"))
        | (unstop_curated_df.LOCATION_ID != col(f"{target_table}.LOCATION_ID"))
        | (unstop_curated_df.LOCATION_NAME != col(f"{target_table}.LOCATION_NAME"))
        | (unstop_curated_df.STATE != col(f"{target_table}.STATE"))
        | (unstop_curated_df.COUNTRY != col(f"{target_table}.COUNTRY"))
    ).update(
        {
            'JOB_TITLE': unstop_curated_df.JOB_TITLE,
            'DESCRIPTION': unstop_curated_df.DESCRIPTION,
            'WORK_MODE': unstop_curated_df.WORK_MODE,
            'ORGANIZATION_ID': unstop_curated_df.ORGANIZATION_ID,
            'ORGANIZATION_NAME': unstop_curated_df.ORGANIZATION_NAME,
            'CANDIDATE_REQ': unstop_curated_df.CANDIDATE_REQ,
            'JOB_SKILLS': unstop_curated_df.JOB_SKILLS,
            'JOB_TYPE': unstop_curated_df.JOB_TYPE,
            'START_REGN_DT': unstop_curated_df.START_REGN_DT,
            'END_REGN_DT': unstop_curated_df.END_REGN_DT,
            'REGN_STATUS': unstop_curated_df.REGN_STATUS,
            'NUM_OF_OPENINGS': unstop_curated_df.NUM_OF_OPENINGS,
            'LAST_UPDATED_AT': unstop_curated_df.LAST_UPDATED_AT,
            'MIN_SALARY': unstop_curated_df.MIN_SALARY,
            'MAX_SALARY': unstop_curated_df.MAX_SALARY,
            'IS_SALARY_VISIBLE': unstop_curated_df.IS_SALARY_VISIBLE,
            'SALARY_PERIOD': unstop_curated_df.SALARY_PERIOD,
            'NUM_OF_REGNS': unstop_curated_df.NUM_OF_REGNS,
            'VIEWS_COUNT': unstop_curated_df.VIEWS_COUNT,
            'APPLICATION_URL': unstop_curated_df.APPLICATION_URL,
            'MIN_EXPERIENCE': unstop_curated_df.MIN_EXPERIENCE,
            'MAX_EXPERIENCE': unstop_curated_df.MAX_EXPERIENCE,
            'LOCATION_ID': unstop_curated_df.LOCATION_ID,
            'LOCATION_NAME': unstop_curated_df.LOCATION_NAME,
            'STATE': unstop_curated_df.STATE,
            'COUNTRY': unstop_curated_df.COUNTRY,
            'BD_UPDATE_DT_TM': unstop_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(1) FROM prod_jobsintel.silver.unstop_jobs
