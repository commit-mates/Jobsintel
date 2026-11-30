# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Curated_Dim_Company
# MAGIC
# MAGIC **Jira:** [JP-27 – Build Table: Company Dimension in Silver Layer](https://yateed1437.atlassian.net/browse/JP-27)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Yateesh Chandra      |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-27) |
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
# MAGIC | November 30th 2026| Yateesh Chandra  | Created Initial Version|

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

# Change capture: unlike the per-source curated loads (BD_CREATE_DT_TM only), the company
# dimension also re-processes rows whose source record was UPDATED since the last load,
# so attribute changes in Silver flow into dim_company.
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
        lit(None).cast("string").alias("INDUSTRY"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        coalesce(col("LAST_UPDATED_AT"), col("BD_UPDATE_DT_TM")).alias("UPDATED_AT"),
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
        lit(None).cast("string").alias("INDUSTRY"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        col("ORG_SIZE").alias("EMPLOYEE_COUNT_RANGE"),
        col("BD_UPDATE_DT_TM").alias("UPDATED_AT"),
    )
)

freshersworld_company_df = (
    source_dfs["freshersworld"]
    .filter(incremental_filter & col("ORGANIZATION_NAME").isNotNull() & (trim(col("ORGANIZATION_NAME")) != ""))
    .select(
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        lit(2).alias("SOURCE_ID"),
        lit(None).cast("string").alias("COMPANY_ID"),
        trim(col("ORGANIZATION_NAME")).alias("COMPANY_NAME"),
        lit(None).cast("string").alias("INDUSTRY"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        col("BD_UPDATE_DT_TM").alias("UPDATED_AT"),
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
        lit(None).cast("string").alias("INDUSTRY"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        col("ORG_SIZE").alias("EMPLOYEE_COUNT_RANGE"),
        coalesce(col("LAST_UPDATED_AT"), col("BD_UPDATE_DT_TM")).alias("UPDATED_AT"),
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
        lit(None).cast("string").alias("INDUSTRY"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        col("BD_UPDATE_DT_TM").alias("UPDATED_AT"),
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
        lit(None).cast("string").alias("INDUSTRY"),
        lit(None).cast("string").alias("COMPANY_TYPE"),
        lit(None).cast("string").alias("WEBSITE"),
        lit(None).cast("string").alias("EMPLOYEE_COUNT_RANGE"),
        coalesce(col("LAST_UPDATED_AT"), col("BD_UPDATE_DT_TM")).alias("UPDATED_AT"),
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
# JP-27 asks for one consolidated row per company across all portals.
# first(..., ignorenulls=True) picks the first non-null attribute across portals sharing the same
# normalised company name; the merge below deduplicates, so a different pick only re-touches
# BD_UPDATE_DT_TM. INDUSTRY / COMPANY_TYPE / WEBSITE stay NULL - the Silver curated tables
# do not carry these attributes yet.
company_curated_df = (
    company_src_df
    .groupBy("COMPANY_KEY")
    .agg(
        first("SOURCE_ID", ignorenulls=True).alias("SOURCE_ID"),
        first("COMPANY_ID", ignorenulls=True).alias("COMPANY_ID"),
        first("COMPANY_NAME", ignorenulls=True).alias("COMPANY_NAME"),
        first("INDUSTRY", ignorenulls=True).alias("INDUSTRY"),
        first("COMPANY_TYPE", ignorenulls=True).alias("COMPANY_TYPE"),
        first("WEBSITE", ignorenulls=True).alias("WEBSITE"),
        first("EMPLOYEE_COUNT_RANGE", ignorenulls=True).alias("EMPLOYEE_COUNT_RANGE"),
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
        | (company_curated_df.INDUSTRY != col(f"{target_table}.INDUSTRY"))
        | (company_curated_df.COMPANY_TYPE != col(f"{target_table}.COMPANY_TYPE"))
        | (company_curated_df.WEBSITE != col(f"{target_table}.WEBSITE"))
        | (company_curated_df.EMPLOYEE_COUNT_RANGE != col(f"{target_table}.EMPLOYEE_COUNT_RANGE"))
        | (company_curated_df.UPDATED_AT != col(f"{target_table}.UPDATED_AT"))
    ).update(
        {
            "SOURCE_ID": company_curated_df.SOURCE_ID,
            "COMPANY_ID": company_curated_df.COMPANY_ID,
            "COMPANY_NAME": company_curated_df.COMPANY_NAME,
            "INDUSTRY": company_curated_df.INDUSTRY,
            "COMPANY_TYPE": company_curated_df.COMPANY_TYPE,
            "WEBSITE": company_curated_df.WEBSITE,
            "EMPLOYEE_COUNT_RANGE": company_curated_df.EMPLOYEE_COUNT_RANGE,
            "UPDATED_AT": company_curated_df.UPDATED_AT,
            "BD_UPDATE_DT_TM": company_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
