# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Load_Silver_Cutshort
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Upsert               |
# MAGIC | **Source**            | prod_jobsintel.bronze.raw_cutshort_jobs            |
# MAGIC | **Target**            | prod_jobsintel.silver.cutshort_jobs |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 8th 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "prod_jobsintel.silver.cutshort_jobs"
source_cutshort_df = spark.table("prod_jobsintel.bronze.raw_cutshort_jobs")
target_cutshort_df = spark.table("prod_jobsintel.silver.cutshort_jobs")

window_spec = Window.partitionBy("JOB_ID") \
                .orderBy(col("POSTED_AT").desc()) \
                .orderBy(col("ORG_FOLLOWERS_COUNT").desc())

# COMMAND ----------

# DBTITLE 1,Incremental Load Filter
max_load_dt = target_cutshort_df.select(max(col('BD_UPDATE_DT_TM'))).collect()[0][0]
print(max_load_dt)

# COMMAND ----------

# DBTITLE 1,normalize_min_salary
@udf
def normalize_min_salary(min_val):
    min_val = min_val.replace('\u20b9', '').replace('$', '').lower()
    if '-' in min_val:
        min_val = min_val.split('-')[0]
        if 'l' in min_val:
            return float(min_val.split('l')[0]) * 100000
        else:
            return float(min_val.replace('k', '')) * 1000
    elif 'upto' in min_val:
        return float('0')

# COMMAND ----------

# DBTITLE 1,normalize_max_salary
@udf
def normalize_max_salary(max_val):
    max_val = max_val.replace('\u20b9', '').replace('$', '').lower()
    if '-' in max_val:
        max_val = max_val.split('-')[1]
        if 'l / yr' in max_val:
            return float(max_val.split('l / yr')[0]) * 100000
        elif 'k / yr' in max_val:
            return float(max_val.split('k / yr')[0]) * 1000
        elif ' / mo' in max_val:
            return float(max_val.split(' / mo')[0]) * 1000 * 12
        else:
            return float(max_val.replace('k', '')) * 1000
    elif 'upto' in max_val:
        print(max_val.split('upto'))
        max_val = max_val.split('upto')[1].strip().replace(' ', '')
        if 'l/yr' in max_val:
            return float(max_val.split('l/yr')[0]) * 100000
        if '/yr' in max_val:
            return float(max_val.split('/yr')[0]) * 100000

# COMMAND ----------

# DBTITLE 1,Transform the raw Data
cutshort_curated_df = source_cutshort_df \
                            .filter(col("BD_UPDATE_DT_TM") > coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))) \
                            .select(
                                get_json_object(col('PAYLOAD'), '$._id').alias("JOB_ID"),
                                get_json_object(col('PAYLOAD'), '$.headline').alias("JOB_TITLE"),
                                get_json_object(col('PAYLOAD'), '$.sanitizedComment').alias("DESCRIPTION"),
                                get_json_object(col('PAYLOAD'), '$.companyDetails.type').alias("JOB_TYPE"),
                                get_json_object(col('PAYLOAD'), '$.companyId._id').alias("COMPANY_ID"),
                                get_json_object(col('PAYLOAD'), '$.companyId.name').alias("ORGANIZATION_NAME"),
                                get_json_object(col('PAYLOAD'), '$.companyDetails.sanitizedDescription').alias("ABOUT_ORGANIZATION"),
                                get_json_object(col('PAYLOAD'), '$.companyDetails.followersCount').cast("int").alias("ORG_FOLLOWERS_COUNT"),
                                get_json_object(col('PAYLOAD'), '$.companyDetails.founded').cast("int").alias("ORGANIZATION_FOUNDED_YEAR"),
                                get_json_object(col('PAYLOAD'), '$.companyDetails.size').alias("ORG_SIZE"),
                                coalesce(
                                    get_json_object(col('PAYLOAD'), '$.hiringIntentShownOn').cast("timestamp").alias("POSTED_DT"),
                                    get_json_object(col('PAYLOAD'), '$.jobFactSummary.postedDate').cast("timestamp").alias("POSTED_DT"),
                                ).alias("POSTED_DT"),
                                get_json_object(col('PAYLOAD'), '$.validThrough').cast("timestamp").alias("VALID_TILL_DT"),
                                get_json_object(col('PAYLOAD'), '$.hiringForClient').cast("boolean").alias("IS_HIRING_FOR_CLIENT"),
                                get_json_object(col('PAYLOAD'), '$.companyDetails.name').alias("CLIENT_NAME"),
                                get_json_object(col('PAYLOAD'), '$.jobFactSummary.locations').alias("LOCATION"),
                                from_json(get_json_object(col('PAYLOAD'), '$.roleTypes'),ArrayType(StringType())).alias("EMPLOYMENT_TYPE"),
                                get_json_object(col('PAYLOAD'), '$.remoteType').alias("REMOTE_TYPE"),
                                round(get_json_object(col('PAYLOAD'), '$.expRange.maxVanity').cast("double"), 2).alias("MAX_EXPERIENCE_YEARS"),
                                round(get_json_object(col('PAYLOAD'), '$.expRange.minVanity').cast('double'), 2).alias("MIN_EXPERIENCE_YEARS"),
                                coalesce(
                                    get_json_object(col('PAYLOAD'), '$.salaryRange.duration'),
                                    lit("YEAR")
                                ).alias("SALARY_UNIT"),
                                coalesce(
                                    get_json_object(col('PAYLOAD'), '$.salaryRange.userMinVanity'),
                                    get_json_object(col('PAYLOAD'), '$.salaryRange.userMin'),
                                    normalize_min_salary(get_json_object(col('PAYLOAD'), '$.salaryRange'))
                                ).try_cast("DECIMAL(20,2)").alias("MIN_SALARY"),
                                coalesce(
                                    get_json_object(col('PAYLOAD'), '$.salaryRange.userMaxVanity'),
                                    get_json_object(col('PAYLOAD'), '$.salaryRange.userMax'),
                                    normalize_max_salary(get_json_object(col('PAYLOAD'), '$.salaryRange'))
                                ).try_cast("DECIMAL(20,2)").alias("MAX_SALARY"),
                                from_json(get_json_object(col('PAYLOAD'), '$.allSkills'),ArrayType(StringType())).alias("JOB_SKILLS"),
                                get_json_object(col('PAYLOAD'), '$.allSkillsObj').alias("JOB_SKILLS_CD_json"),
                                get_json_object(col('PAYLOAD'), '$.publicUrl').alias("JOB_URL")
                             )\
                            .dropDuplicates()

# COMMAND ----------

# DBTITLE 1,Map the values as per the JOB Skills
cutshort_cond_df = cutshort_curated_df \
                            .withColumn("JOB_SKILLS_CD",from_json(col("JOB_SKILLS_CD_json"), MapType(StringType(), StringType()))) \
                            .withColumn("CLIENT_NAME", when(col("IS_HIRING_FOR_CLIENT") == True, col("CLIENT_NAME")).otherwise(lit(None)))

# COMMAND ----------

# DBTITLE 1,Rank and store the latest jobs
cutshort_rnk_df = cutshort_cond_df \
                    .withColumn("rnk", row_number().over(window_spec)) \
                    .filter(col("rnk") == 1)

# COMMAND ----------

# DBTITLE 1,Drop unnecessary Fields
final_cutshort_df = cutshort_rnk_df \
                    .drop(col("rnk"), col("JOB_SKILLS_CD_json")) \
                    .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
                    .withColumn("BD_UPDATE_DT_TM", current_timestamp()) 

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
final_cutshort_df \
    .mergeInto(
        target_table,
        final_cutshort_df.JOB_ID == col(f"{target_table}.JOB_ID")
    ) \
    .whenMatched(
        (final_cutshort_df.JOB_TITLE != col(f"{target_table}.JOB_TITLE"))
        | (final_cutshort_df.DESCRIPTION != col(f"{target_table}.DESCRIPTION"))
        | (final_cutshort_df.JOB_TYPE != col(f"{target_table}.JOB_TYPE"))
        | (final_cutshort_df.COMPANY_ID != col(f"{target_table}.COMPANY_ID"))
        | (final_cutshort_df.ORGANIZATION_NAME != col(f"{target_table}.ORGANIZATION_NAME"))
        | (final_cutshort_df.ABOUT_ORGANIZATION != col(f"{target_table}.ABOUT_ORGANIZATION"))
        | (final_cutshort_df.ORG_FOLLOWERS_COUNT != col(f"{target_table}.ORG_FOLLOWERS_COUNT"))
        | (final_cutshort_df.ORGANIZATION_FOUNDED_YEAR != col(f"{target_table}.ORGANIZATION_FOUNDED_YEAR"))
        | (final_cutshort_df.ORG_SIZE != col(f"{target_table}.ORG_SIZE"))
        | (final_cutshort_df.POSTED_DT != col(f"{target_table}.POSTED_DT"))
        | (final_cutshort_df.IS_HIRING_FOR_CLIENT != col(f"{target_table}.IS_HIRING_FOR_CLIENT"))
        | (final_cutshort_df.CLIENT_NAME != col(f"{target_table}.CLIENT_NAME"))
        | (final_cutshort_df.LOCATION != col(f"{target_table}.LOCATION"))
        | (final_cutshort_df.EMPLOYMENT_TYPE != col(f"{target_table}.EMPLOYMENT_TYPE"))
        | (final_cutshort_df.REMOTE_TYPE != col(f"{target_table}.REMOTE_TYPE"))
        | (final_cutshort_df.MAX_EXPERIENCE_YEARS != col(f"{target_table}.MAX_EXPERIENCE_YEARS"))
        | (final_cutshort_df.MIN_EXPERIENCE_YEARS != col(f"{target_table}.MIN_EXPERIENCE_YEARS"))
        | (final_cutshort_df.SALARY_UNIT != col(f"{target_table}.SALARY_UNIT"))
        | (final_cutshort_df.MIN_SALARY != col(f"{target_table}.MIN_SALARY"))
        | (final_cutshort_df.MAX_SALARY != col(f"{target_table}.MAX_SALARY"))
        | (final_cutshort_df.JOB_SKILLS != col(f"{target_table}.JOB_SKILLS"))
    ).update(
        {
            'JOB_TITLE': final_cutshort_df.JOB_TITLE,
            'DESCRIPTION': final_cutshort_df.DESCRIPTION,
            'JOB_TYPE': final_cutshort_df.JOB_TYPE,
            'COMPANY_ID': final_cutshort_df.COMPANY_ID,
            'ORGANIZATION_NAME': final_cutshort_df.ORGANIZATION_NAME,
            'ABOUT_ORGANIZATION': final_cutshort_df.ABOUT_ORGANIZATION,
            'ORG_FOLLOWERS_COUNT': final_cutshort_df.ORG_FOLLOWERS_COUNT,
            'ORGANIZATION_FOUNDED_YEAR': final_cutshort_df.ORGANIZATION_FOUNDED_YEAR,
            'ORG_SIZE': final_cutshort_df.ORG_SIZE,
            'POSTED_DT': final_cutshort_df.POSTED_DT,
            'IS_HIRING_FOR_CLIENT': final_cutshort_df.IS_HIRING_FOR_CLIENT,
            'CLIENT_NAME': final_cutshort_df.CLIENT_NAME,
            'LOCATION': final_cutshort_df.LOCATION,
            'EMPLOYMENT_TYPE': final_cutshort_df.EMPLOYMENT_TYPE,
            'REMOTE_TYPE': final_cutshort_df.REMOTE_TYPE,
            'MAX_EXPERIENCE_YEARS': final_cutshort_df.MAX_EXPERIENCE_YEARS,
            'MIN_EXPERIENCE_YEARS': final_cutshort_df.MIN_EXPERIENCE_YEARS,
            'SALARY_UNIT': final_cutshort_df.SALARY_UNIT,
            'MIN_SALARY': final_cutshort_df.MIN_SALARY,
            'MAX_SALARY': final_cutshort_df.MAX_SALARY,
            'JOB_SKILLS': final_cutshort_df.JOB_SKILLS,
            'JOB_URL': final_cutshort_df.JOB_URL,
            'JOB_SKILLS_CD': final_cutshort_df.JOB_SKILLS_CD,
            'BD_UPDATE_DT_TM': final_cutshort_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
