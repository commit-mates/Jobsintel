# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Curated_Site_Profile
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Upsert (SCD Type 1)  |
# MAGIC | **Source**            | ultra_jobsintel.silver.{apna, cutshort, freshersworld, jobcliff, joinsaarthi, unstop}_jobs (location columns) |
# MAGIC | **Target**            | ultra_jobsintel.silver.site_profile |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 30th 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC | December 1st 2026 | Sahithi Gudivada  | Added LATITUDE/LONGITUDE (Apna, Jobcliff) and PINCODE|

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "ultra_jobsintel.silver.site_profile"

source_dfs = {
    "apna":          spark.table("ultra_jobsintel.silver.apna_jobs"),
    "cutshort":      spark.table("ultra_jobsintel.silver.cutshort_jobs"),
    "freshersworld": spark.table("ultra_jobsintel.silver.freshersworld_jobs"),
    "jobcliff":      spark.table("ultra_jobsintel.silver.jobcliff_jobs"),
    "joinsaarthi":   spark.table("ultra_jobsintel.silver.joinsaarthi_jobs"),
    "unstop":        spark.table("ultra_jobsintel.silver.unstop_jobs"),
}

target_site_profile_df = spark.table(target_table)
max_load_dt = target_site_profile_df.select(max(col("BD_UPDATE_DT_TM"))).collect()[0][0]

# Change capture: also re-process rows whose source record was UPDATED since the last load.
incremental_cutoff = coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))
incremental_filter = greatest(col("BD_CREATE_DT_TM"), col("BD_UPDATE_DT_TM")) > incremental_cutoff

# COMMAND ----------

# DBTITLE 1,Transform the Source Data - One Location Frame per Portal
apna_location_df = source_dfs["apna"] \
                    .filter(
                        incremental_filter & 
                        (((col("ADDR_CITY_NAME").isNotNull()) & 
                        (trim(col("ADDR_CITY_NAME")) != "")) | (col("ADDR_STATE").isNotNull()))
                    ) \
                    .select(
                        trim(col("ADDR_CITY_NAME")).alias("CITY"),
                        trim(col("ADDR_STATE")).alias("STATE"),
                        lit("India").alias("COUNTRY"),
                        lit(None).cast("string").alias("LOCATION_NAME"),
                        col("ADDR_LATITUDE").cast("double").alias("LATITUDE"),
                        col("ADDR_LONGITUDE").cast("double").alias("LONGITUDE"),
                        col("PINCODE").cast("string").alias("PINCODE"),
                        lit(1).alias("SOURCE_ID"),
                    )

freshersworld_location_df = source_dfs["freshersworld"] \
                            .filter(
                                incremental_filter &
                                (col("JOB_LOCATION").isNotNull()) & 
                                (size(col("JOB_LOCATION")) > 0)
                            ) \
                            .select(explode(col("JOB_LOCATION")).alias("JOB_LOCATION_ADDRESS")) \
                            .select(
                                nullif(trim(col("JOB_LOCATION_ADDRESS.address.addressLocality")), lit("NA")).alias("CITY"),
                                nullif(trim(col("JOB_LOCATION_ADDRESS.address.addressRegion")), lit("NA")).alias("STATE"),
                                nullif(trim(col("JOB_LOCATION_ADDRESS.address.addressCountry")), lit("NA")).alias("COUNTRY"),
                                lit(None).cast("string").alias("LOCATION_NAME"),
                                lit(None).cast("double").alias("LATITUDE"),
                                lit(None).cast("double").alias("LONGITUDE"),
                                nullif(trim(col("JOB_LOCATION_ADDRESS.address.postalCode")), lit("NA")).cast("string").alias("PINCODE"),
                                lit(2).alias("SOURCE_ID"),
                            ) \
                            .filter(
                                ((col("CITY").isNotNull()) & (trim(col("CITY")) != ""))
                                | ((col("STATE").isNotNull()) & (trim(col("STATE")) != ""))
                                | ((col("COUNTRY").isNotNull()) & (trim(col("COUNTRY")) != ""))
                            )

jobcliff_location_df = source_dfs["jobcliff"] \
                        .filter(
                                incremental_filter & 
                                (((col("ADDR_CITY").isNotNull()) & 
                                (trim(col("ADDR_CITY")) != "")) | (col("ADDR_STATE").isNotNull()) | (col("ADDR_COUNTRY").isNotNull())
                                )
                        ) \
                        .select(
                            trim(col("ADDR_CITY")).alias("CITY"),
                            trim(col("ADDR_STATE")).alias("STATE"),
                            trim(col("ADDR_COUNTRY")).alias("COUNTRY"),
                            col("LOCATION").alias("LOCATION_NAME"),
                            col("ADDR_LATITUDE").cast("double").alias("LATITUDE"),
                            col("ADDR_LONGITUDE").cast("double").alias("LONGITUDE"),
                            nullif(regexp_extract(col("LOCATION"), r",\s*(\d{6})", 1), lit("")).cast("string").alias("PINCODE"),
                            lit(3).alias("SOURCE_ID"),
                        )

unstop_location_df = source_dfs["unstop"] \
                        .filter(
                            incremental_filter & 
                            (((col("LOCATION_NAME").isNotNull()) & 
                            (trim(col("LOCATION_NAME")) != "")) | (col("STATE").isNotNull()) | (col("COUNTRY").isNotNull()))
                        ) \
                        .select(
                            trim(col("LOCATION_NAME")).alias("CITY"),
                            trim(col("STATE")).alias("STATE"),
                            trim(col("COUNTRY")).alias("COUNTRY"),
                            trim(col("LOCATION_NAME")).alias("LOCATION_NAME"),
                            lit(None).cast("double").alias("LATITUDE"),
                            lit(None).cast("double").alias("LONGITUDE"),
                            nullif(regexp_extract(trim(col("LOCATION_NAME")), r",\s*(\d{6})", 1), lit("")).cast("string").alias("PINCODE"),
                            lit(4).alias("SOURCE_ID"),
                        )

joinsaarthi_location_df = source_dfs["joinsaarthi"] \
                            .filter(
                                incremental_filter & 
                                (col("COMPANY_ADDR").isNotNull()) & 
                                (trim(col("COMPANY_ADDR")) != "")
                            ) \
                            .select(
                                lit(None).cast("string").alias("CITY"),
                                lit(None).cast("string").alias("STATE"),
                                lit(None).cast("string").alias("COUNTRY"),
                                trim(col("COMPANY_ADDR")).alias("LOCATION_NAME"),
                                lit(None).cast("double").alias("LATITUDE"),
                                lit(None).cast("double").alias("LONGITUDE"),
                                nullif(regexp_extract(col("COMPANY_ADDR"), r",\s*(\d{6})", 1), lit("")).cast("string").alias("PINCODE"),
                                lit(5).alias("SOURCE_ID"),
                            )

cutshort_location_df = source_dfs["cutshort"] \
                        .filter(
                            incremental_filter & 
                            (col("LOCATION").isNotNull()) &
                            (trim(col("LOCATION")) != "")
                        ) \
                        .select(
                            lit(None).cast("string").alias("CITY"),
                            lit(None).cast("string").alias("STATE"),
                            lit(None).cast("string").alias("COUNTRY"),
                            trim(col("LOCATION")).alias("LOCATION_NAME"),
                            lit(None).cast("double").alias("LATITUDE"),
                            lit(None).cast("double").alias("LONGITUDE"),
                            nullif(regexp_extract(col("LOCATION"), r",\s*(\d{6})", 1), lit("")).cast("string").alias("PINCODE"),
                            lit(6).alias("SOURCE_ID"),
                        )

location_src_df = apna_location_df \
                    .unionByName(jobcliff_location_df) \
                    .unionByName(unstop_location_df) \
                    .unionByName(cutshort_location_df) \
                    .unionByName(freshersworld_location_df) \
                    .unionByName(joinsaarthi_location_df)

# COMMAND ----------

# DBTITLE 1,Derive Location Keys and Consolidate
# LOCATION_KEY: MD5 of the normalised city|state|country when structured parts exist,
# otherwise MD5 of the raw location text (so every distinct source location gets its own key).
location_keyed_df = location_src_df.withColumn(
    "LOCATION_KEY",
    when(
        ((col("CITY").isNotNull()) & (trim(col("CITY")) != ""))
        | ((col("STATE").isNotNull()) & (trim(col("STATE")) != ""))
        | ((col("COUNTRY").isNotNull()) & (trim(col("COUNTRY")) != "")),
        md5(concat_ws(
            "|",
            lower(trim(coalesce(col("CITY"), lit("")))),
            lower(trim(coalesce(col("STATE"), lit("")))),
            lower(trim(coalesce(col("COUNTRY"), lit("")))),
        )),
    ).otherwise(
        md5(lower(trim(col("LOCATION_NAME"))))
    ),
)

# COMMAND ----------

# DBTITLE 1,Consolidate the data
site_profile_curated_df = location_keyed_df \
                            .groupBy("LOCATION_KEY") \
                            .agg(
                                first("CITY", ignorenulls=True).alias("CITY"),
                                first("STATE", ignorenulls=True).alias("STATE"),
                                first("COUNTRY", ignorenulls=True).alias("COUNTRY"),
                                first("LOCATION_NAME", ignorenulls=True).alias("LOCATION_NAME"),
                                first("LATITUDE", ignorenulls=True).alias("LATITUDE"),
                                first("LONGITUDE", ignorenulls=True).alias("LONGITUDE"),
                                first("PINCODE", ignorenulls=True).alias("PINCODE"),
                                min("SOURCE_ID").alias("SOURCE_ID"),
                            ) \
                            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
                            .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
site_profile_curated_df \
    .mergeInto(
        target_table,
        site_profile_curated_df.LOCATION_KEY == col(f"{target_table}.LOCATION_KEY")
    ) \
    .whenMatched(
        (site_profile_curated_df.CITY != col(f"{target_table}.CITY"))
        | (site_profile_curated_df.STATE != col(f"{target_table}.STATE"))
        | (site_profile_curated_df.COUNTRY != col(f"{target_table}.COUNTRY"))
        | (site_profile_curated_df.LOCATION_NAME != col(f"{target_table}.LOCATION_NAME"))
        | (site_profile_curated_df.LATITUDE != col(f"{target_table}.LATITUDE"))
        | (site_profile_curated_df.LONGITUDE != col(f"{target_table}.LONGITUDE"))
        | (site_profile_curated_df.PINCODE != col(f"{target_table}.PINCODE"))
        | (site_profile_curated_df.SOURCE_ID != col(f"{target_table}.SOURCE_ID"))
    ).update(
        {
            "CITY": site_profile_curated_df.CITY,
            "STATE": site_profile_curated_df.STATE,
            "COUNTRY": site_profile_curated_df.COUNTRY,
            "LOCATION_NAME": site_profile_curated_df.LOCATION_NAME,
            "LATITUDE": site_profile_curated_df.LATITUDE,
            "LONGITUDE": site_profile_curated_df.LONGITUDE,
            "PINCODE": site_profile_curated_df.PINCODE,
            "SOURCE_ID": site_profile_curated_df.SOURCE_ID,
            "BD_UPDATE_DT_TM": site_profile_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
