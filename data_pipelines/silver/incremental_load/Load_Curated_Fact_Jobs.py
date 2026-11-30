# Databricks notebook source
# DBTITLE 1,Load curated fact_jobs (SCD2 logic)
# MAGIC %md
# MAGIC # Load Curated Fact Jobs (SCD Type 2)
# MAGIC
# MAGIC Transform, deduplicate, and upsert unioned jobs from all portals. Implements SCD Type 2 (business key: SOURCE_ID + JOB_ID; a change in any tracked attribute - title, salary, status, dates, skills, company or location key - closes the current version and inserts a new one).
# MAGIC
# MAGIC Acceptance criteria (JP-11):
# MAGIC - Each job occurrence is captured as a version when significant attributes change (title, salary, etc).
# MAGIC - All source data mapped to target, with missing values handled per-column.
# MAGIC - Upsert logic via mergeInto using effective_start_date, effective_end_date, is_current.
# MAGIC - Batch ETL; supports incremental loads using BD_CREATE_DT_TM/BD_UPDATE_DT_TM filters on sources.
# MAGIC - Null/unknowns explicitly handled.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "ultra_jobsintel.silver.fact_jobs"

source_dfs = {
    "apna":          spark.table("ultra_jobsintel.silver.apna_jobs"),
    "cutshort":      spark.table("ultra_jobsintel.silver.cutshort_jobs"),
    "freshersworld": spark.table("ultra_jobsintel.silver.freshersworld_jobs"),
    "jobcliff":      spark.table("ultra_jobsintel.silver.jobcliff_jobs"),
    "joinsaarthi":   spark.table("ultra_jobsintel.silver.joinsaarthi_jobs"),
    "unstop":        spark.table("ultra_jobsintel.silver.unstop_jobs"),
}

target_fact_jobs_df = spark.table(target_table)
max_load_dt = target_fact_jobs_df.select(max(col("BD_UPDATE_DT_TM"))).collect()[0][0]

# Change capture: also re-process rows whose source record was UPDATED since the last load,
# so attribute changes flow into fact_jobs as new SCD2 versions.
incremental_cutoff = coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))
incremental_filter = greatest(col("BD_CREATE_DT_TM"), col("BD_UPDATE_DT_TM")) > incremental_cutoff

# COMMAND ----------

# DBTITLE 1,Transform the Source Data - One Normalised Frame per Portal
# COMPANY_KEY / LOCATION_KEY are derived with the SAME rules as dim_company (JP-27) and
# site_profile, so fact rows join cleanly to the dimensions.

apna_fact_df = (
    source_dfs["apna"]
    .filter(incremental_filter)
    .select(
        lit(1).alias("SOURCE_ID"),
        col("JOB_ID").cast("string").alias("JOB_ID"),
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        # apna carries no country column - same 'India' assumption as site_profile
        md5(concat_ws("|", lower(trim(coalesce(col("ADDR_CITY_NAME"), lit("")))), lower(trim(coalesce(col("ADDR_STATE"), lit("")))), lit("india"))).alias("LOCATION_KEY"),
        trim(col("JOB_TITLE")).alias("JOB_TITLE"),
        trim(col("JOB_TYPE")).alias("JOB_TYPE"),
        trim(col("JOB_CATEGORY")).alias("JOB_CATEGORY"),
        when(col("IS_WFH"), "Remote").otherwise("On-site").alias("WORK_MODE"),
        lit(None).cast("string").alias("JOB_STATUS"),
        col("CREATE_DT").cast("timestamp").alias("POSTED_DT"),
        col("EXPIRE_DT").cast("timestamp").alias("EXPIRE_DT"),
        col("MIN_SALARY").cast("double").alias("MIN_SALARY"),
        col("MAX_SALARY").cast("double").alias("MAX_SALARY"),
        lit(None).cast("string").alias("SALARY_UNIT"),
        col("MIN_EXPERIENCE").cast("double").alias("MIN_EXPERIENCE"),
        col("MAX_EXPERIENCE").cast("double").alias("MAX_EXPERIENCE"),
        col("NUM_OF_OPENINGS").cast("long").alias("NUM_OF_OPENINGS"),
        lit(None).cast("string").alias("JOB_URL"),
        lit(None).cast("array<string>").alias("SKILLS"),
        col("BD_CREATE_DT_TM").alias("SRC_BD_CREATE_DT_TM"),
        col("BD_UPDATE_DT_TM").alias("SRC_BD_UPDATE_DT_TM"),
    )
)

cutshort_fact_df = (
    source_dfs["cutshort"]
    .filter(incremental_filter)
    .select(
        lit(6).alias("SOURCE_ID"),
        col("JOB_ID").cast("string").alias("JOB_ID"),
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        md5(lower(trim(col("LOCATION")))).alias("LOCATION_KEY"),
        trim(col("JOB_TITLE")).alias("JOB_TITLE"),
        trim(col("JOB_TYPE")).alias("JOB_TYPE"),
        lit(None).cast("string").alias("JOB_CATEGORY"),
        trim(col("REMOTE_TYPE")).alias("WORK_MODE"),
        lit(None).cast("string").alias("JOB_STATUS"),
        col("POSTED_DT").alias("POSTED_DT"),
        col("VALID_TILL_DT").alias("EXPIRE_DT"),
        col("MIN_SALARY").cast("double").alias("MIN_SALARY"),
        col("MAX_SALARY").cast("double").alias("MAX_SALARY"),
        trim(col("SALARY_UNIT")).alias("SALARY_UNIT"),
        col("MIN_EXPERIENCE_YEARS").cast("double").alias("MIN_EXPERIENCE"),
        col("MAX_EXPERIENCE_YEARS").cast("double").alias("MAX_EXPERIENCE"),
        lit(None).cast("long").alias("NUM_OF_OPENINGS"),
        trim(col("JOB_URL")).alias("JOB_URL"),
        col("JOB_SKILLS").cast("array<string>").alias("SKILLS"),
        col("BD_CREATE_DT_TM").alias("SRC_BD_CREATE_DT_TM"),
        col("BD_UPDATE_DT_TM").alias("SRC_BD_UPDATE_DT_TM"),
    )
)

freshersworld_fact_df = (
    source_dfs["freshersworld"]
    .filter(incremental_filter)
    .select(
        lit(2).alias("SOURCE_ID"),
        col("JOB_ID").cast("string").alias("JOB_ID"),
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        # site_profile explodes JOB_LOCATION; the fact row keys on the FIRST location (known gap)
        md5(lower(trim(element_at(col("JOB_LOCATION"), 1)))).alias("LOCATION_KEY"),
        trim(col("JOB_TITLE")).alias("JOB_TITLE"),
        trim(col("EMPLOYMENT_TYPE")).alias("JOB_TYPE"),
        lit(None).cast("string").alias("JOB_CATEGORY"),
        trim(col("JOB_LOCATION_TYPE")).alias("WORK_MODE"),
        lit(None).cast("string").alias("JOB_STATUS"),
        col("POSTED_AT").alias("POSTED_DT"),
        col("VALID_TILL_DT").alias("EXPIRE_DT"),
        col("MIN_SALARY").cast("double").alias("MIN_SALARY"),
        col("MAX_SALARY").cast("double").alias("MAX_SALARY"),
        trim(col("SALARY_UNIT")).alias("SALARY_UNIT"),
        # EXPERIENCE_IN_MONTHS is a single value - converted to years for both bounds
        round(col("EXPERIENCE_IN_MONTHS") / 12.0, 1).cast("double").alias("MIN_EXPERIENCE"),
        round(col("EXPERIENCE_IN_MONTHS") / 12.0, 1).cast("double").alias("MAX_EXPERIENCE"),
        lit(None).cast("long").alias("NUM_OF_OPENINGS"),
        trim(col("JOB_URL")).alias("JOB_URL"),
        lit(None).cast("array<string>").alias("SKILLS"),
        col("BD_CREATE_DT_TM").alias("SRC_BD_CREATE_DT_TM"),
        col("BD_UPDATE_DT_TM").alias("SRC_BD_UPDATE_DT_TM"),
    )
)

jobcliff_fact_df = (
    source_dfs["jobcliff"]
    .filter(incremental_filter)
    .select(
        lit(3).alias("SOURCE_ID"),
        col("JOB_ID").cast("string").alias("JOB_ID"),
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        when(
            ((col("ADDR_CITY").isNotNull()) & (trim(col("ADDR_CITY")) != ""))
            | ((col("ADDR_STATE").isNotNull()) & (trim(col("ADDR_STATE")) != ""))
            | ((col("ADDR_COUNTRY").isNotNull()) & (trim(col("ADDR_COUNTRY")) != "")),
            md5(concat_ws("|", lower(trim(coalesce(col("ADDR_CITY"), lit("")))), lower(trim(coalesce(col("ADDR_STATE"), lit("")))), lower(trim(coalesce(col("ADDR_COUNTRY"), lit(""))))))
        ).otherwise(md5(lower(trim(col("LOCATION"))))).alias("LOCATION_KEY"),
        trim(col("JOB_TITLE")).alias("JOB_TITLE"),
        trim(col("JOB_TYPE")).alias("JOB_TYPE"),
        lit(None).cast("string").alias("JOB_CATEGORY"),
        trim(col("WORK_MODE")).alias("WORK_MODE"),
        trim(col("JOB_STATUS")).alias("JOB_STATUS"),
        col("JOB_POSTED_DT").cast("timestamp").alias("POSTED_DT"),
        col("EXPIRE_DT").cast("timestamp").alias("EXPIRE_DT"),
        col("MIN_SALARY").cast("double").alias("MIN_SALARY"),
        col("MAX_SALARY").cast("double").alias("MAX_SALARY"),
        lit(None).cast("string").alias("SALARY_UNIT"),
        col("MIN_EXPERIENCE").cast("double").alias("MIN_EXPERIENCE"),
        col("MAX_EXPERIENCE").cast("double").alias("MAX_EXPERIENCE"),
        col("NUM_OF_OPENINGS").cast("long").alias("NUM_OF_OPENINGS"),
        trim(col("JOB_URL")).alias("JOB_URL"),
        expr("transform(JOB_SKILLS, x -> x['skill_name'])").alias("SKILLS"),
        col("BD_CREATE_DT_TM").alias("SRC_BD_CREATE_DT_TM"),
        col("BD_UPDATE_DT_TM").alias("SRC_BD_UPDATE_DT_TM"),
    )
)

joinsaarthi_fact_df = (
    source_dfs["joinsaarthi"]
    .filter(incremental_filter)
    .select(
        lit(5).alias("SOURCE_ID"),
        col("JOB_ID").cast("string").alias("JOB_ID"),
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        md5(lower(trim(col("COMPANY_ADDR")))).alias("LOCATION_KEY"),
        trim(col("JOB_TITLE")).alias("JOB_TITLE"),
        trim(col("JOB_TYPE")).alias("JOB_TYPE"),
        lit(None).cast("string").alias("JOB_CATEGORY"),
        lit(None).cast("string").alias("WORK_MODE"),
        lit(None).cast("string").alias("JOB_STATUS"),
        col("CREATE_DT").cast("timestamp").alias("POSTED_DT"),
        col("EXPIRE_DT").cast("timestamp").alias("EXPIRE_DT"),
        col("MIN_SALARY").cast("double").alias("MIN_SALARY"),
        col("MAX_SALARY").cast("double").alias("MAX_SALARY"),
        lit(None).cast("string").alias("SALARY_UNIT"),
        col("MIN_EXP").cast("double").alias("MIN_EXPERIENCE"),
        col("MAX_EXP").cast("double").alias("MAX_EXPERIENCE"),
        col("NUM_OF_OPENINGS").cast("long").alias("NUM_OF_OPENINGS"),
        lit(None).cast("string").alias("JOB_URL"),
        lit(None).cast("array<string>").alias("SKILLS"),
        col("BD_CREATE_DT_TM").alias("SRC_BD_CREATE_DT_TM"),
        col("BD_UPDATE_DT_TM").alias("SRC_BD_UPDATE_DT_TM"),
    )
)

unstop_fact_df = (
    source_dfs["unstop"]
    .filter(incremental_filter)
    .select(
        lit(4).alias("SOURCE_ID"),
        col("JOB_ID").cast("string").alias("JOB_ID"),
        md5(lower(trim(col("ORGANIZATION_NAME")))).alias("COMPANY_KEY"),
        md5(concat_ws("|", lower(trim(coalesce(col("LOCATION_NAME"), lit("")))), lower(trim(coalesce(col("STATE"), lit("")))), lower(trim(coalesce(col("COUNTRY"), lit("")))))).alias("LOCATION_KEY"),
        trim(col("JOB_TITLE")).alias("JOB_TITLE"),
        trim(col("JOB_TYPE")).alias("JOB_TYPE"),
        lit(None).cast("string").alias("JOB_CATEGORY"),
        trim(col("WORK_MODE")).alias("WORK_MODE"),
        trim(col("REGN_STATUS")).alias("JOB_STATUS"),
        col("START_REGN_DT").cast("timestamp").alias("POSTED_DT"),
        col("END_REGN_DT").cast("timestamp").alias("EXPIRE_DT"),
        col("MIN_SALARY").cast("double").alias("MIN_SALARY"),
        col("MAX_SALARY").cast("double").alias("MAX_SALARY"),
        trim(col("SALARY_PERIOD")).alias("SALARY_UNIT"),
        col("MIN_EXPERIENCE").cast("double").alias("MIN_EXPERIENCE"),
        col("MAX_EXPERIENCE").cast("double").alias("MAX_EXPERIENCE"),
        col("NUM_OF_OPENINGS").cast("long").alias("NUM_OF_OPENINGS"),
        trim(col("APPLICATION_URL")).alias("JOB_URL"),
        expr("transform(JOB_SKILLS, x -> x.skill)").alias("SKILLS"),
        col("BD_CREATE_DT_TM").alias("SRC_BD_CREATE_DT_TM"),
        col("BD_UPDATE_DT_TM").alias("SRC_BD_UPDATE_DT_TM"),
    )
)

# COMMAND ----------

# DBTITLE 1,Union Sources and Build SCD2 Versions
fact_src_df = (
    apna_fact_df
    .unionByName(cutshort_fact_df)
    .unionByName(freshersworld_fact_df)
    .unionByName(jobcliff_fact_df)
    .unionByName(joinsaarthi_fact_df)
    .unionByName(unstop_fact_df)
)

# SCD2 business key: SOURCE_ID + JOB_ID (JOB_ID is not unique across portals).
# If several source records for the same business key arrive in one batch,
# only the NEWEST (by source BD_UPDATE_DT_TM) is versioned - known simplification.
batch_rank = Window.partitionBy("SOURCE_ID", "JOB_ID").orderBy(col("SRC_BD_UPDATE_DT_TM").desc())

# Significant attributes tracked for change detection (JP-11): company, location,
# title, type, category, work mode, status, dates, salary, experience, openings, URL, skills.
# JOB_KEY = xxhash64(SOURCE_ID | JOB_ID | tracked attributes) -> a distinct JOB_KEY is a NEW VERSION.
version_attrs = concat_ws(
    "|",
    coalesce(col("COMPANY_KEY"), lit("")),
    coalesce(col("LOCATION_KEY"), lit("")),
    coalesce(trim(col("JOB_TITLE")), lit("")),
    coalesce(trim(col("JOB_TYPE")), lit("")),
    coalesce(trim(col("JOB_CATEGORY")), lit("")),
    coalesce(trim(col("WORK_MODE")), lit("")),
    coalesce(trim(col("JOB_STATUS")), lit("")),
    coalesce(col("POSTED_DT").cast("string"), lit("")),
    coalesce(col("EXPIRE_DT").cast("string"), lit("")),
    coalesce(col("MIN_SALARY").cast("string"), lit("")),
    coalesce(col("MAX_SALARY").cast("string"), lit("")),
    coalesce(trim(col("SALARY_UNIT")), lit("")),
    coalesce(col("MIN_EXPERIENCE").cast("string"), lit("")),
    coalesce(col("MAX_EXPERIENCE").cast("string"), lit("")),
    coalesce(col("NUM_OF_OPENINGS").cast("string"), lit("")),
    coalesce(trim(col("JOB_URL")), lit("")),
    coalesce(to_json(col("SKILLS")), lit("[]")),
)

fact_curated_df = (
    fact_src_df
    .withColumn("_rn", row_number().over(batch_rank))
    .filter(col("_rn") == 1)
    .drop("_rn")
    .withColumn("JOB_KEY", xxhash64(concat_ws("|", col("SOURCE_ID"), col("JOB_ID"), version_attrs)))
    .withColumn("IS_CURRENT", lit(True))
    .withColumn("EFFECTIVE_START_TS", current_timestamp())
    .withColumn("EFFECTIVE_END_TS", lit(None).cast("timestamp"))
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
    .drop("SRC_BD_CREATE_DT_TM", "SRC_BD_UPDATE_DT_TM")
)

# COMMAND ----------

# DBTITLE 1,SCD2 Merge Step 1 - Close Outdated Current Versions
# Step 1 of the SCD2 upsert: for business keys whose tracked attributes changed
# (different JOB_KEY), close the currently-open version. Runs BEFORE the insert merge
# so the new version is inserted right after the old one is closed. Idempotent: a
# re-run of an unchanged batch matches nothing (same JOB_KEY / already closed).
fact_curated_df \
    .mergeInto(
        target_table,
        (fact_curated_df.SOURCE_ID == col(f"{target_table}.SOURCE_ID"))
        & (fact_curated_df.JOB_ID == col(f"{target_table}.JOB_ID"))
        & (col(f"{target_table}.IS_CURRENT"))
        & (fact_curated_df.JOB_KEY != col(f"{target_table}.JOB_KEY"))
    ) \
    .whenMatched().update(
        {
            "EFFECTIVE_END_TS": fact_curated_df.EFFECTIVE_START_TS,
            "IS_CURRENT": lit(False),
            "BD_UPDATE_DT_TM": fact_curated_df.BD_UPDATE_DT_TM,
        }
    ) \
    .merge()

# COMMAND ----------

# DBTITLE 1,SCD2 Merge Step 2 - Insert New Versions
# Step 2 of the SCD2 upsert: insert versions that do not exist yet
# (initial load and new attribute versions alike).
fact_curated_df \
    .mergeInto(
        target_table,
        fact_curated_df.JOB_KEY == col(f"{target_table}.JOB_KEY")
    ) \
    .whenNotMatched().insertAll() \
    .merge()

# COMMAND ----------

# DBTITLE 1,Validate SCD2 Invariants
target_fact_jobs_df = spark.table(target_table)

print(f"fact_jobs rows: {target_fact_jobs_df.count()}")
print(f"distinct business keys: {target_fact_jobs_df.select('SOURCE_ID', 'JOB_ID').distinct().count()}")

# SCD2 invariant: every business key must have EXACTLY one IS_CURRENT version.
broken_keys = (
    target_fact_jobs_df
    .groupBy("SOURCE_ID", "JOB_ID")
    .agg(sum(when(col("IS_CURRENT"), 1).otherwise(0)).alias("CURRENT_ROWS"))
    .filter(col("CURRENT_ROWS") != 1)
    .count()
)
print(f"business keys without exactly one current version: {broken_keys}")

# Closed versions must have EFFECTIVE_END_TS set; current versions must not.
bad_versions = target_fact_jobs_df.filter(
    (col("IS_CURRENT") & col("EFFECTIVE_END_TS").isNotNull())
    | (~col("IS_CURRENT") & col("EFFECTIVE_END_TS").isNull())
).count()
print(f"versions with inconsistent IS_CURRENT / EFFECTIVE_END_TS: {bad_versions}")
