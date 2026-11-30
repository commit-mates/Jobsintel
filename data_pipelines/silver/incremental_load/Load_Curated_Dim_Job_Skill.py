# Databricks notebook source
# DBTITLE 1,Documentation
# MAGIC %md
# MAGIC ## Load_Curated_Dim_Job_Skill
# MAGIC
# MAGIC **Jira:** [JP-9 – Build Table: Skill Dimension in Silver Layer](https://yateed1437.atlassian.net/browse/JP-9)
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Yateesh Chandra      |
# MAGIC | **Business Logic By** | Yateesh Chandra (Jira story JP-9) |
# MAGIC | **Load Strategy**     | Upsert (SCD Type 1)  |
# MAGIC | **Source**            | ultra_jobsintel.silver.{cutshort, jobcliff, unstop}_jobs (JOB_SKILLS arrays) |
# MAGIC | **Target**            | ultra_jobsintel.silver.dim_job_skill |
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
target_table = "ultra_jobsintel.silver.dim_job_skill"

# Only these curated tables carry a JOB_SKILLS array:
#   unstop    -> array<struct<id, skill>>     (skill text in the 'skill' field)
#   jobcliff  -> array<map<string, string>>   (skill text under the 'skill_name' key)
#   cutshort  -> array<string>                (skill text as plain strings)
source_dfs = {
    "unstop":   spark.table("ultra_jobsintel.silver.unstop_jobs"),
    "jobcliff": spark.table("ultra_jobsintel.silver.jobcliff_jobs"),
    "cutshort": spark.table("ultra_jobsintel.silver.cutshort_jobs"),
}

target_dim_job_skill_df = spark.table(target_table)
max_load_dt = target_dim_job_skill_df.select(max(col("BD_UPDATE_DT_TM"))).collect()[0][0]

# Change capture: also re-process rows whose source record was UPDATED since the last load.
incremental_cutoff = coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))
incremental_filter = greatest(col("BD_CREATE_DT_TM"), col("BD_UPDATE_DT_TM")) > incremental_cutoff

# COMMAND ----------

# DBTITLE 1,Transform the Source Data - Explode Skill Arrays
unstop_skills_df = (
    source_dfs["unstop"]
    .filter(incremental_filter & (col("JOB_SKILLS").isNotNull()) & (size(col("JOB_SKILLS")) > 0))
    .select(
        col("JOB_ID").cast("string").alias("JOB_ID"),
        explode(col("JOB_SKILLS")).alias("SKILL"),
    )
    .select(
        col("JOB_ID"),
        lit(4).alias("SOURCE_ID"),
        trim(col("SKILL.skill")).alias("SKILL_NAME"),
    )
)

jobcliff_skills_df = (
    source_dfs["jobcliff"]
    .filter(incremental_filter & (col("JOB_SKILLS").isNotNull()) & (size(col("JOB_SKILLS")) > 0))
    .select(
        col("JOB_ID").cast("string").alias("JOB_ID"),
        explode(col("JOB_SKILLS")).alias("SKILL"),
    )
    .select(
        col("JOB_ID"),
        lit(3).alias("SOURCE_ID"),
        trim(col("SKILL").getItem("skill_name")).alias("SKILL_NAME"),
    )
)

cutshort_skills_df = (
    source_dfs["cutshort"]
    .filter(incremental_filter & (col("JOB_SKILLS").isNotNull()) & (size(col("JOB_SKILLS")) > 0))
    .select(
        col("JOB_ID").cast("string").alias("JOB_ID"),
        lit(6).alias("SOURCE_ID"),
        explode(col("JOB_SKILLS")).alias("SKILL_NAME"),
    )
)

skills_src_df = (
    unstop_skills_df
    .unionByName(jobcliff_skills_df)
    .unionByName(cutshort_skills_df)
    .filter((col("SKILL_NAME").isNotNull()) & (trim(col("SKILL_NAME")) != ""))
)

# COMMAND ----------

# DBTITLE 1,Derive Deterministic Skill Keys
# SKILL_KEY is deterministic (xxhash64 of source_id|job_id|skill_name) so re-loads produce the
# same key and the merge below is idempotent. SKILL_NAME is trimmed for keying; full
# standardisation (e.g. "React.js" vs "React") needs a skills dictionary - known gap.
skills_curated_df = (
    skills_src_df
    .withColumn(
        "SKILL_KEY",
        xxhash64(concat_ws("|", col("SOURCE_ID"), col("JOB_ID"), lower(col("SKILL_NAME")))),
    )
    .dropDuplicates(["SKILL_KEY"])
    .withColumn("BD_CREATE_DT_TM", current_timestamp())
    .withColumn("BD_UPDATE_DT_TM", current_timestamp())
)

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
skills_curated_df \
    .mergeInto(
        target_table,
        skills_curated_df.SKILL_KEY == col(f"{target_table}.SKILL_KEY")
    ) \
    .whenMatched(
        (skills_curated_df.JOB_ID != col(f"{target_table}.JOB_ID"))
        | (skills_curated_df.SOURCE_ID != col(f"{target_table}.SOURCE_ID"))
        | (skills_curated_df.SKILL_NAME != col(f"{target_table}.SKILL_NAME"))
    ).update(
        {
            "JOB_ID": skills_curated_df.JOB_ID,
            "SOURCE_ID": skills_curated_df.SOURCE_ID,
            "SKILL_NAME": skills_curated_df.SKILL_NAME,
            "BD_UPDATE_DT_TM": skills_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
