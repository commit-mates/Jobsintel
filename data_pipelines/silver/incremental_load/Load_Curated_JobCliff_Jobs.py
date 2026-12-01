# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Load_Silver_JobCliff
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Upsert               |
# MAGIC | **Source**            | ultra_jobsintel.bronze.raw_jobcliff_jobs            |
# MAGIC | **Target**            | ultra_jobsintel.silver.jobcliff_jobs |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 22nd 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC | November 30th 2026| Sahithi Gudivada | Derived MIN_SALARY/MAX_SALARY from salary_range; added incremental filter and upsert merge|
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "ultra_jobsintel.silver.jobcliff_jobs"
source_jobcliff_df = spark.table("ultra_jobsintel.bronze.raw_jobcliff_jobs")
target_jobcliff_df = spark.table("ultra_jobsintel.silver.jobcliff_jobs")
max_load_dt = target_jobcliff_df.select(max(col('BD_UPDATE_DT_TM'))).collect()[0][0]

# COMMAND ----------

# DBTITLE 1,Incremental Load Filter
print(max_load_dt)

# COMMAND ----------

# DBTITLE 1,Transform the raw Data
jobcliff_curated_df = source_jobcliff_df \
                    .filter(col("BD_CREATE_DT_TM") > coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))) \
                    .select(
                        get_json_object(col('PAYLOAD'), '$.id').cast("long").alias("JOB_ID"),
                        get_json_object(col('PAYLOAD'), '$.job_title').alias("JOB_TITLE"),
                        get_json_object(col('PAYLOAD'), '$.about_job').alias("DESCRIPTION"),
                        get_json_object(col('PAYLOAD'), '$.job_type').alias("JOB_TYPE"),
                        get_json_object(col('PAYLOAD'), '$.employer.organization_name').alias("ORGANIZATION_NAME"),
                        get_json_object(col('PAYLOAD'), '$.employer.organization_city').alias("ORGANIZATION_CITY"),
                        get_json_object(col('PAYLOAD'), '$.employer.organization_description').alias("ORGANIZATION_DESC"),
                        get_json_object(col('PAYLOAD'), '$.employer.no_of_employees').alias("ORG_SIZE"),
                        get_json_object(col('PAYLOAD'), '$.employer.id').cast("long").alias("EMPLOYER_ID"),
                        get_json_object(col('PAYLOAD'), '$.employer.mobile_number').try_cast("long").alias("MOBILE_NUMBER_1"),
                        get_json_object(col('PAYLOAD'), '$.alt_mobile').try_cast("long").alias("MOBILE_NUMBER_2"),
                        get_json_object(col('PAYLOAD'), '$.employer.address').alias("EMPLOYER_ADDR"),
                        get_json_object(col('PAYLOAD'), '$.employer.designation').alias("EMPLOYER_DESIGNATION"),
                        get_json_object(col('PAYLOAD'), '$.employer.created_at').cast("timestamp").alias("EMPLOYER_REGD_DT"),
                        get_json_object(col('PAYLOAD'), '$.applied_promo_code').alias("APPLIED_PROMO_CD"),
                        get_json_object(col('PAYLOAD'), '$.payment_amount').cast("float").alias("PAYMENT_AMOUNT"),
                        get_json_object(col('PAYLOAD'), '$.payment_id').alias("PAYMENT_ID"),
                        get_json_object(col('PAYLOAD'), '$.payment_status').alias("PAYMENT_STATUS"),
                        get_json_object(col('PAYLOAD'), '$.subscription_expiry_date').cast("timestamp").alias("SUB_EXP_DT"),
                        get_json_object(col('PAYLOAD'), '$.updated_at').cast("timestamp").alias("PROFILE_UPDATE_DT"),
                        get_json_object(col('PAYLOAD'), '$.employer.city').alias("ADDR_CITY"),
                        get_json_object(col('PAYLOAD'), '$.employer.country').alias("ADDR_COUNTRY"),
                        get_json_object(col('PAYLOAD'), '$.employer.state').alias("ADDR_STATE"),
                        get_json_object(col('PAYLOAD'), '$.job_latitude').cast("float").alias("ADDR_LATITUDE"),
                        get_json_object(col('PAYLOAD'), '$.job_longitude').cast("float").alias("ADDR_LONGITUDE"),
                        get_json_object(col('PAYLOAD'), '$.created_at').cast("date").alias("JOB_POSTED_DT"),
                        get_json_object(col('PAYLOAD'), '$.apply_by').cast("date").alias("EXPIRE_DT"),
                        get_json_object(col('PAYLOAD'), '$.duration').alias("JOB_DURATION"),
                        get_json_object(col('PAYLOAD'), '$.updated_at').cast("timestamp").alias("LAST_UPDATED_AT"),
                        get_json_object(col('PAYLOAD'), '$.openings').cast("long").alias("NUM_OF_OPENINGS"),
                        get_json_object(col('PAYLOAD'), '$.job_location').alias("WORK_MODE"),
                        get_json_object(col('PAYLOAD'), '$.working_location').alias("LOCATION"),
                        get_json_object(col('PAYLOAD'), '$.job_date').alias("AVAILABILITY"),
                        get_json_object(col('PAYLOAD'), '$.status').alias("JOB_STATUS"),
                        get_json_object(col('PAYLOAD'), '$.who_can_apply').alias("ELIGIBILITY"),
                        get_json_object(col('PAYLOAD'), '$.min_experience').try_cast("long").alias("MIN_EXPERIENCE"),
                        get_json_object(col('PAYLOAD'), '$.max_experience').try_cast("long").alias("MAX_EXPERIENCE"),
                        regexp_extract(regexp_replace(get_json_object(col('PAYLOAD'), '$.salary_range'), ',', ''), r'(\d+)', 1).try_cast("float").alias("MIN_SALARY"),
                        regexp_extract(regexp_replace(get_json_object(col('PAYLOAD'), '$.salary_range'), ',', ''), r'(\d+)\s*-\s*(\d+)', 2).try_cast("float").alias("MAX_SALARY"),
                        from_json(get_json_object(col('PAYLOAD'), '$.jobPerks'), ArrayType(MapType(StringType(), StringType()))).alias("JOB_PERKS"),
                        from_json(get_json_object(col('PAYLOAD'), '$.jobSkills'), ArrayType(MapType(StringType(), StringType()))).alias("JOB_SKILLS"),
                        from_json(get_json_object(col('PAYLOAD'), '$.jobCertificates'), ArrayType(MapType(StringType(), StringType()))).alias("JOB_CERTIFICATES"),
                        get_json_object(col('PAYLOAD'), '$.application_url').alias("JOB_URL")
                    ) \
                    .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
                    .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

# DBTITLE 1,Merge into Target Silver Table
jobcliff_curated_df \
    .mergeInto(
        target_table,
        jobcliff_curated_df.JOB_ID == col(f"{target_table}.JOB_ID")
    ) \
    .whenMatched(
        (jobcliff_curated_df.JOB_TITLE != col(f"{target_table}.JOB_TITLE"))
        | (jobcliff_curated_df.DESCRIPTION != col(f"{target_table}.DESCRIPTION"))
        | (jobcliff_curated_df.JOB_TYPE != col(f"{target_table}.JOB_TYPE"))
        | (jobcliff_curated_df.ORGANIZATION_NAME != col(f"{target_table}.ORGANIZATION_NAME"))
        | (jobcliff_curated_df.ORGANIZATION_CITY != col(f"{target_table}.ORGANIZATION_CITY"))
        | (jobcliff_curated_df.ORGANIZATION_DESC != col(f"{target_table}.ORGANIZATION_DESC"))
        | (jobcliff_curated_df.ORG_SIZE != col(f"{target_table}.ORG_SIZE"))
        | (jobcliff_curated_df.EMPLOYER_ID != col(f"{target_table}.EMPLOYER_ID"))
        | (jobcliff_curated_df.MOBILE_NUMBER_1 != col(f"{target_table}.MOBILE_NUMBER_1"))
        | (jobcliff_curated_df.MOBILE_NUMBER_2 != col(f"{target_table}.MOBILE_NUMBER_2"))
        | (jobcliff_curated_df.EMPLOYER_ADDR != col(f"{target_table}.EMPLOYER_ADDR"))
        | (jobcliff_curated_df.EMPLOYER_DESIGNATION != col(f"{target_table}.EMPLOYER_DESIGNATION"))
        | (jobcliff_curated_df.EMPLOYER_REGD_DT != col(f"{target_table}.EMPLOYER_REGD_DT"))
        | (jobcliff_curated_df.APPLIED_PROMO_CD != col(f"{target_table}.APPLIED_PROMO_CD"))
        | (jobcliff_curated_df.PAYMENT_AMOUNT != col(f"{target_table}.PAYMENT_AMOUNT"))
        | (jobcliff_curated_df.PAYMENT_ID != col(f"{target_table}.PAYMENT_ID"))
        | (jobcliff_curated_df.PAYMENT_STATUS != col(f"{target_table}.PAYMENT_STATUS"))
        | (jobcliff_curated_df.SUB_EXP_DT != col(f"{target_table}.SUB_EXP_DT"))
        | (jobcliff_curated_df.PROFILE_UPDATE_DT != col(f"{target_table}.PROFILE_UPDATE_DT"))
        | (jobcliff_curated_df.ADDR_CITY != col(f"{target_table}.ADDR_CITY"))
        | (jobcliff_curated_df.ADDR_COUNTRY != col(f"{target_table}.ADDR_COUNTRY"))
        | (jobcliff_curated_df.ADDR_STATE != col(f"{target_table}.ADDR_STATE"))
        | (jobcliff_curated_df.ADDR_LATITUDE != col(f"{target_table}.ADDR_LATITUDE"))
        | (jobcliff_curated_df.ADDR_LONGITUDE != col(f"{target_table}.ADDR_LONGITUDE"))
        | (jobcliff_curated_df.JOB_POSTED_DT != col(f"{target_table}.JOB_POSTED_DT"))
        | (jobcliff_curated_df.EXPIRE_DT != col(f"{target_table}.EXPIRE_DT"))
        | (jobcliff_curated_df.JOB_DURATION != col(f"{target_table}.JOB_DURATION"))
        | (jobcliff_curated_df.LAST_UPDATED_AT != col(f"{target_table}.LAST_UPDATED_AT"))
        | (jobcliff_curated_df.NUM_OF_OPENINGS != col(f"{target_table}.NUM_OF_OPENINGS"))
        | (jobcliff_curated_df.WORK_MODE != col(f"{target_table}.WORK_MODE"))
        | (jobcliff_curated_df.LOCATION != col(f"{target_table}.LOCATION"))
        | (jobcliff_curated_df.AVAILABILITY != col(f"{target_table}.AVAILABILITY"))
        | (jobcliff_curated_df.JOB_STATUS != col(f"{target_table}.JOB_STATUS"))
        | (jobcliff_curated_df.ELIGIBILITY != col(f"{target_table}.ELIGIBILITY"))
        | (jobcliff_curated_df.MIN_EXPERIENCE != col(f"{target_table}.MIN_EXPERIENCE"))
        | (jobcliff_curated_df.MAX_EXPERIENCE != col(f"{target_table}.MAX_EXPERIENCE"))
        | (jobcliff_curated_df.MIN_SALARY != col(f"{target_table}.MIN_SALARY"))
        | (jobcliff_curated_df.MAX_SALARY != col(f"{target_table}.MAX_SALARY"))
        | (to_json(jobcliff_curated_df.JOB_PERKS) != to_json(col(f"{target_table}.JOB_PERKS")))
        | (to_json(jobcliff_curated_df.JOB_SKILLS) != to_json(col(f"{target_table}.JOB_SKILLS")))
        | (to_json(jobcliff_curated_df.JOB_CERTIFICATES) != to_json(col(f"{target_table}.JOB_CERTIFICATES")))
        | (jobcliff_curated_df.JOB_URL != col(f"{target_table}.JOB_URL"))
    ).update(
        {
            'JOB_TITLE': jobcliff_curated_df.JOB_TITLE,
            'DESCRIPTION': jobcliff_curated_df.DESCRIPTION,
            'JOB_TYPE': jobcliff_curated_df.JOB_TYPE,
            'ORGANIZATION_NAME': jobcliff_curated_df.ORGANIZATION_NAME,
            'ORGANIZATION_CITY': jobcliff_curated_df.ORGANIZATION_CITY,
            'ORGANIZATION_DESC': jobcliff_curated_df.ORGANIZATION_DESC,
            'ORG_SIZE': jobcliff_curated_df.ORG_SIZE,
            'EMPLOYER_ID': jobcliff_curated_df.EMPLOYER_ID,
            'MOBILE_NUMBER_1': jobcliff_curated_df.MOBILE_NUMBER_1,
            'MOBILE_NUMBER_2': jobcliff_curated_df.MOBILE_NUMBER_2,
            'EMPLOYER_ADDR': jobcliff_curated_df.EMPLOYER_ADDR,
            'EMPLOYER_DESIGNATION': jobcliff_curated_df.EMPLOYER_DESIGNATION,
            'EMPLOYER_REGD_DT': jobcliff_curated_df.EMPLOYER_REGD_DT,
            'APPLIED_PROMO_CD': jobcliff_curated_df.APPLIED_PROMO_CD,
            'PAYMENT_AMOUNT': jobcliff_curated_df.PAYMENT_AMOUNT,
            'PAYMENT_ID': jobcliff_curated_df.PAYMENT_ID,
            'PAYMENT_STATUS': jobcliff_curated_df.PAYMENT_STATUS,
            'SUB_EXP_DT': jobcliff_curated_df.SUB_EXP_DT,
            'PROFILE_UPDATE_DT': jobcliff_curated_df.PROFILE_UPDATE_DT,
            'ADDR_CITY': jobcliff_curated_df.ADDR_CITY,
            'ADDR_COUNTRY': jobcliff_curated_df.ADDR_COUNTRY,
            'ADDR_STATE': jobcliff_curated_df.ADDR_STATE,
            'ADDR_LATITUDE': jobcliff_curated_df.ADDR_LATITUDE,
            'ADDR_LONGITUDE': jobcliff_curated_df.ADDR_LONGITUDE,
            'JOB_POSTED_DT': jobcliff_curated_df.JOB_POSTED_DT,
            'EXPIRE_DT': jobcliff_curated_df.EXPIRE_DT,
            'JOB_DURATION': jobcliff_curated_df.JOB_DURATION,
            'LAST_UPDATED_AT': jobcliff_curated_df.LAST_UPDATED_AT,
            'NUM_OF_OPENINGS': jobcliff_curated_df.NUM_OF_OPENINGS,
            'WORK_MODE': jobcliff_curated_df.WORK_MODE,
            'LOCATION': jobcliff_curated_df.LOCATION,
            'AVAILABILITY': jobcliff_curated_df.AVAILABILITY,
            'JOB_STATUS': jobcliff_curated_df.JOB_STATUS,
            'ELIGIBILITY': jobcliff_curated_df.ELIGIBILITY,
            'MIN_EXPERIENCE': jobcliff_curated_df.MIN_EXPERIENCE,
            'MAX_EXPERIENCE': jobcliff_curated_df.MAX_EXPERIENCE,
            'MIN_SALARY': jobcliff_curated_df.MIN_SALARY,
            'MAX_SALARY': jobcliff_curated_df.MAX_SALARY,
            'JOB_PERKS': jobcliff_curated_df.JOB_PERKS,
            'JOB_SKILLS': jobcliff_curated_df.JOB_SKILLS,
            'JOB_CERTIFICATES': jobcliff_curated_df.JOB_CERTIFICATES,
            'JOB_URL': jobcliff_curated_df.JOB_URL,
            'BD_UPDATE_DT_TM': jobcliff_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
