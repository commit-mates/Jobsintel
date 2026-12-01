# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Curated_Dim_Company
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra |
# MAGIC | **Load Strategy**     | Upsert (SCD Type 1)  |
# MAGIC | **Source**            | ultra_jobsintel.silver.{apna, cutshort, freshersworld, jobcliff, joinsaarthi, unstop}_jobs |
# MAGIC | **Target**            | ultra_jobsintel.silver.dim_company |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Created Initial Version [ [JP-27] ](https://yateed1437.atlassian.net/browse/JP-27)|
# MAGIC | December 1st 2026 | Sahithi Gudivada  | Added COMPANY_DESC, COMPANY_FOUNDED_IN, COMPANY_FOLLOWERS_COUNT, DEPARTMENT_ID/NAME, CATEGORY_ID/NAME, LOCATION_KEY (maps to site_profile)|

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "ultra_jobsintel.silver.dim_company"

source_dfs = {
    "apna":          spark.table("ultra_jobsintel.silver.apna_jobs"),
    "cutshort":      spark.table("ultra_jobsintel.silver.cutshort_jobs"),
    "freshersworld": spark.table("ultra_jobsintel.silver.freshersworld_jobs"),
    "jobcliff":      spark.table("ultra_jobsintel.silver.jobcliff_jobs"),
    "joinsaarthi":   spark.table("ultra_jobsintel.silver.joinsaarthi_jobs"),
    "unstop":        spark.table("ultra_jobsintel.silver.unstop_jobs"),
}

target_dim_company_df = spark.table(target_table)
max_load_dt = target_dim_company_df.select(max(col("BD_UPDATE_DT_TM"))).collect()[0][0]

incremental_cutoff = coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))
incremental_filter = greatest(col("BD_CREATE_DT_TM"), col("BD_UPDATE_DT_TM")) > incremental_cutoff

# COMMAND ----------

# DBTITLE 1,Transform the Source Data - One Company Frame per Portal
apna_company_df = (
    source_dfs["apna"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(1).alias("SOURCE_ID"),
        col("ORGANIZATION_ID").cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        lit(None).cast("string").alias("COMPANY_DESC"),
        lit(None).cast("int").alias("COMPANY_FOUNDED_IN"),
        lit(None).cast("int").alias("COMPANY_FOLLOWERS_COUNT"),
        col("DEPARTMENT_ID").cast("string").alias("DEPARTMENT_ID"),
        trim(col("DEPARTMENT_NAME")).alias("DEPARTMENT_NAME"),
        col("CATEGORY_ID").cast("string").alias("CATEGORY_ID"),
        trim(col("JOB_CATEGORY")).alias("CATEGORY_NAME"),
        when(
            ((col("ADDR_CITY_NAME").isNotNull()) & (trim(col("ADDR_CITY_NAME")) != ""))
            | ((col("ADDR_STATE").isNotNull()) & (trim(col("ADDR_STATE")) != "")),
            md5(concat_ws(
                "|",
                lower(trim(coalesce(col("ADDR_CITY_NAME"), lit("")))),
                lower(trim(coalesce(col("ADDR_STATE"), lit("")))),
                lit("india"),
            )),
        ).alias("LOCATION_KEY"),
        col("LAST_UPDATED_AT").cast("timestamp").alias("UPDATED_AT"),
    )
)

cutshort_company_df = (
    source_dfs["cutshort"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(6).alias("SOURCE_ID"),
        col("COMPANY_ID").cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        col("JOB_TYPE").cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        col("ORG_SIZE").alias("EMPLOYEE_COUNT_RANGE"),
        col("ABOUT_ORGANIZATION").alias("COMPANY_DESC"),
        col("ORGANIZATION_FOUNDED_YEAR").alias("COMPANY_FOUNDED_IN"),
        col("ORG_FOLLOWERS_COUNT").alias("COMPANY_FOLLOWERS_COUNT"),
        lit(None).cast("string").alias("DEPARTMENT_ID"),
        lit(None).cast("string").alias("DEPARTMENT_NAME"),
        lit(None).cast("string").alias("CATEGORY_ID"),
        lit(None).cast("string").alias("CATEGORY_NAME"),
        when((col("LOCATION").isNotNull()) & (trim(col("LOCATION")) != ""), md5(lower(trim(col("LOCATION"))))).alias("LOCATION_KEY"),
        coalesce(col("POSTED_DT"), lit(None)).cast("timestamp").alias("UPDATED_AT"),
    )
)

fw_location_address = col("JOB_LOCATION").getItem(0).getField("address")
fw_city = nullif(trim(fw_location_address.getField("addressLocality")), lit("NA"))
fw_state = nullif(trim(fw_location_address.getField("addressRegion")), lit("NA"))
fw_country = nullif(trim(fw_location_address.getField("addressCountry")), lit("NA"))

freshersworld_company_df = (
    source_dfs["freshersworld"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(2).alias("SOURCE_ID"),
        lit(None).cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        lit(None).cast("string").alias("COMPANY_DESC"),
        lit(None).cast("int").alias("COMPANY_FOUNDED_IN"),
        lit(None).cast("int").alias("COMPANY_FOLLOWERS_COUNT"),
        lit(None).cast("string").alias("DEPARTMENT_ID"),
        lit(None).cast("string").alias("DEPARTMENT_NAME"),
        lit(None).cast("string").alias("CATEGORY_ID"),
        lit(None).cast("string").alias("CATEGORY_NAME"),
        when(
            (fw_city.isNotNull() & (trim(fw_city) != ""))
            | (fw_state.isNotNull() & (trim(fw_state) != ""))
            | (fw_country.isNotNull() & (trim(fw_country) != "")),
            md5(concat_ws(
                "|",
                lower(trim(coalesce(fw_city, lit("")))),
                lower(trim(coalesce(fw_state, lit("")))),
                lower(trim(coalesce(fw_country, lit("")))),
            )),
        ).alias("LOCATION_KEY"),
        coalesce(col("POSTED_AT"), lit(None)).cast("timestamp").alias("UPDATED_AT"),
    )
)

jobcliff_company_df = (
    source_dfs["jobcliff"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(3).alias("SOURCE_ID"),
        lit(None).cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        col("ORG_SIZE").alias("EMPLOYEE_COUNT_RANGE"),
        col("ORGANIZATION_DESC").alias("COMPANY_DESC"),
        lit(None).cast("int").alias("COMPANY_FOUNDED_IN"),
        lit(None).cast("int").alias("COMPANY_FOLLOWERS_COUNT"),
        lit(None).cast("string").alias("DEPARTMENT_ID"),
        lit(None).cast("string").alias("DEPARTMENT_NAME"),
        lit(None).cast("string").alias("CATEGORY_ID"),
        lit(None).cast("string").alias("CATEGORY_NAME"),
        when(
            ((col("ADDR_CITY").isNotNull()) & (trim(col("ADDR_CITY")) != ""))
            | ((col("ADDR_STATE").isNotNull()) & (trim(col("ADDR_STATE")) != ""))
            | ((col("ADDR_COUNTRY").isNotNull()) & (trim(col("ADDR_COUNTRY")) != "")),
            md5(concat_ws(
                "|",
                lower(trim(coalesce(col("ADDR_CITY"), lit("")))),
                lower(trim(coalesce(col("ADDR_STATE"), lit("")))),
                lower(trim(coalesce(col("ADDR_COUNTRY"), lit("")))),
            )),
        ).otherwise(
            when((col("LOCATION").isNotNull()) & (trim(col("LOCATION")) != ""), md5(lower(trim(col("LOCATION")))))
        ).alias("LOCATION_KEY"),
        col("LAST_UPDATED_AT").cast("timestamp").alias("UPDATED_AT"),
    )
)

joinsaarthi_company_df = (
    source_dfs["joinsaarthi"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(5).alias("SOURCE_ID"),
        col("ORGANIZATION_ID").cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        col("ABOUT_ORGANIZATION").alias("COMPANY_DESC"),
        lit(None).cast("int").alias("COMPANY_FOUNDED_IN"),
        lit(None).cast("int").alias("COMPANY_FOLLOWERS_COUNT"),
        lit(None).cast("string").alias("DEPARTMENT_ID"),
        lit(None).cast("string").alias("DEPARTMENT_NAME"),
        lit(None).cast("string").alias("CATEGORY_ID"),
        lit(None).cast("string").alias("CATEGORY_NAME"),
        when((col("COMPANY_ADDR").isNotNull()) & (trim(col("COMPANY_ADDR")) != ""), md5(lower(trim(col("COMPANY_ADDR"))))).alias("LOCATION_KEY"),
        coalesce(col("CREATE_DT"),lit(None)).cast("timestamp").alias("UPDATED_AT"),
    )
)

unstop_company_df = (
    source_dfs["unstop"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(4).alias("SOURCE_ID"),
        col("ORGANIZATION_ID").cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        lit(None).cast("string").alias("COMPANY_DESC"),
        lit(None).cast("int").alias("COMPANY_FOUNDED_IN"),
        lit(None).cast("int").alias("COMPANY_FOLLOWERS_COUNT"),
        lit(None).cast("string").alias("DEPARTMENT_ID"),
        lit(None).cast("string").alias("DEPARTMENT_NAME"),
        lit(None).cast("string").alias("CATEGORY_ID"),
        lit(None).cast("string").alias("CATEGORY_NAME"),
        when(
            ((col("LOCATION_NAME").isNotNull()) & (trim(col("LOCATION_NAME")) != ""))
            | ((col("STATE").isNotNull()) & (trim(col("STATE")) != ""))
            | ((col("COUNTRY").isNotNull()) & (trim(col("COUNTRY")) != "")),
            md5(concat_ws(
                "|",
                lower(trim(coalesce(col("LOCATION_NAME"), lit("")))),
                lower(trim(coalesce(col("STATE"), lit("")))),
                lower(trim(coalesce(col("COUNTRY"), lit("")))),
            )),
        ).alias("LOCATION_KEY"),
        coalesce(col("LAST_UPDATED_AT"), col("START_REGN_DT")).cast("timestamp").alias("UPDATED_AT"),
    )
)

company_src_df = (
    apna_company_df
    .unionByName(cutshort_company_df)
    .unionByName(freshersworld_company_df)
    .unionByName(jobcliff_company_df)
    .unionByName(joinsaarthi_company_df)
    .unionByName(unstop_company_df)
)

# COMMAND ----------

# DBTITLE 1,Consolidate One Row Per Company
company_curated_df = (
    company_src_df
    .groupBy("COMPANY_KEY")
    .agg(
        first("SOURCE_ID", ignorenulls=True).alias("SOURCE_ID"),
        first("COMPANY_ID", ignorenulls=True).alias("COMPANY_ID"),
        first("COMPANY_NAME", ignorenulls=True).alias("COMPANY_NAME"),
        first("COMPANY_TYPE", ignorenulls=True).alias("COMPANY_TYPE"),
        first("WEBSITE", ignorenulls=True).alias("WEBSITE"),
        first("EMPLOYEE_COUNT_RANGE", ignorenulls=True).alias("EMPLOYEE_COUNT_RANGE"),
        first("COMPANY_DESC", ignorenulls=True).alias("COMPANY_DESC"),
        first("COMPANY_FOUNDED_IN", ignorenulls=True).alias("COMPANY_FOUNDED_IN"),
        first("COMPANY_FOLLOWERS_COUNT", ignorenulls=True).alias("COMPANY_FOLLOWERS_COUNT"),
        first("DEPARTMENT_ID", ignorenulls=True).alias("DEPARTMENT_ID"),
        first("DEPARTMENT_NAME", ignorenulls=True).alias("DEPARTMENT_NAME"),
        first("CATEGORY_ID", ignorenulls=True).alias("CATEGORY_ID"),
        first("CATEGORY_NAME", ignorenulls=True).alias("CATEGORY_NAME"),
        first("LOCATION_KEY", ignorenulls=True).alias("LOCATION_KEY"),
        max("UPDATED_AT").alias("UPDATED_AT"),
    )
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
company_curated_df \
    .mergeInto(
        target_table,
        company_curated_df.COMPANY_KEY == col(f"{target_table}.COMPANY_KEY")
    ) \
    .whenMatched(
        (company_curated_df.SOURCE_ID != col(f"{target_table}.SOURCE_ID"))
        | (company_curated_df.COMPANY_ID != col(f"{target_table}.COMPANY_ID"))
        | (company_curated_df.COMPANY_NAME != col(f"{target_table}.COMPANY_NAME"))
        | (company_curated_df.COMPANY_TYPE != col(f"{target_table}.COMPANY_TYPE"))
        | (company_curated_df.WEBSITE != col(f"{target_table}.WEBSITE"))
        | (company_curated_df.EMPLOYEE_COUNT_RANGE != col(f"{target_table}.EMPLOYEE_COUNT_RANGE"))
        | (company_curated_df.COMPANY_DESC != col(f"{target_table}.COMPANY_DESC"))
        | (company_curated_df.COMPANY_FOUNDED_IN != col(f"{target_table}.COMPANY_FOUNDED_IN"))
        | (company_curated_df.COMPANY_FOLLOWERS_COUNT != col(f"{target_table}.COMPANY_FOLLOWERS_COUNT"))
        | (company_curated_df.DEPARTMENT_ID != col(f"{target_table}.DEPARTMENT_ID"))
        | (company_curated_df.DEPARTMENT_NAME != col(f"{target_table}.DEPARTMENT_NAME"))
        | (company_curated_df.CATEGORY_ID != col(f"{target_table}.CATEGORY_ID"))
        | (company_curated_df.CATEGORY_NAME != col(f"{target_table}.CATEGORY_NAME"))
        | (company_curated_df.LOCATION_KEY != col(f"{target_table}.LOCATION_KEY"))
        | (company_curated_df.UPDATED_AT != col(f"{target_table}.UPDATED_AT"))
    ).update(
        {
            "SOURCE_ID": company_curated_df.SOURCE_ID,
            "COMPANY_ID": company_curated_df.COMPANY_ID,
            "COMPANY_NAME": company_curated_df.COMPANY_NAME,
            "COMPANY_TYPE": company_curated_df.COMPANY_TYPE,
            "WEBSITE": company_curated_df.WEBSITE,
            "EMPLOYEE_COUNT_RANGE": company_curated_df.EMPLOYEE_COUNT_RANGE,
            "COMPANY_DESC": company_curated_df.COMPANY_DESC,
            "COMPANY_FOUNDED_IN": company_curated_df.COMPANY_FOUNDED_IN,
            "COMPANY_FOLLOWERS_COUNT": company_curated_df.COMPANY_FOLLOWERS_COUNT,
            "DEPARTMENT_ID": company_curated_df.DEPARTMENT_ID,
            "DEPARTMENT_NAME": company_curated_df.DEPARTMENT_NAME,
            "CATEGORY_ID": company_curated_df.CATEGORY_ID,
            "CATEGORY_NAME": company_curated_df.CATEGORY_NAME,
            "LOCATION_KEY": company_curated_df.LOCATION_KEY,
            "UPDATED_AT": company_curated_df.UPDATED_AT,
            "BD_UPDATE_DT_TM": company_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
