# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Load_Silver_Joinsaarthi
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Upsert               |
# MAGIC | **Source**            | ultra_jobsintel.bronze.raw_joinsaarthi_jobs            |
# MAGIC | **Target**            | ultra_jobsintel.silver.joinsaarthi_jobs |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | November 21st 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import *
from pyspark.sql.types import *
import re

# COMMAND ----------

# DBTITLE 1,Initialize Variables and Dataframes
target_table = "ultra_jobsintel.silver.joinsaarthi_jobs"
source_joinsaarthi_df = spark.table("ultra_jobsintel.bronze.raw_joinsaarthi_jobs")
target_joinsaarthi_df = spark.table("ultra_jobsintel.silver.joinsaarthi_jobs")
max_load_dt = target_joinsaarthi_df.select(max(col('BD_UPDATE_DT_TM'))).collect()[0][0]

# COMMAND ----------

print(max_load_dt)

# COMMAND ----------

# DBTITLE 1,private function to extract numbers
def _extract_numbers(exp_str):
    """Helper to normalize text and extract integers."""
    if not exp_str:
        return "", []

    text = str(exp_str).lower().strip()
    word_to_num = {
        "zero": "0",
        "one": "1",
        "two": "2",
        "three": "3",
        "four": "4",
        "five": "5",
        "six": "6",
        "seven": "7",
        "eight": "8",
        "nine": "9",
        "ten": "10",
    }
    for word, digit in word_to_num.items():
        text = re.sub(rf"\b{word}\b", digit, text)

    numbers = [int(n) for n in re.findall(r"\d+", text)]
    return text, numbers

# COMMAND ----------

# DBTITLE 1,Function to define the maximum experience
def get_max_exp(exp_str):
    text, numbers = _extract_numbers(exp_str)
    if not numbers:
        return None

    if len(numbers) >= 2:
        return numbers[1]

    if re.search(r"(at least|minimum|min|\+)", text):
        return None

    return numbers[0]

# COMMAND ----------

# DBTITLE 1,Function to define the minimum experience
def get_min_exp(exp_str):
    text, numbers = _extract_numbers(exp_str)
    if not numbers:
        return None

    # If range (e.g., "2-4 years"), return the first number
    if len(numbers) >= 2:
        return numbers[0]

    # If single number, return None only if it explicitly states an upper limit
    if re.search(r"(up to|maximum|max|less than|under)", text):
        return None

    return numbers[0]

# COMMAND ----------

# DBTITLE 1,Register UDF Functions
get_min_exp_udf = udf(get_min_exp, IntegerType())
get_max_exp_udf = udf(get_max_exp, IntegerType())

# COMMAND ----------

# DBTITLE 1,Transform the raw Data
joinsaarthi_curated_df = source_joinsaarthi_df \
                    .filter(col("BD_CREATE_DT_TM") > coalesce(lit(max_load_dt), lit("2001-01-01 00:00:00").cast("timestamp"))) \
                    .select(
                        get_json_object(col('PAYLOAD'), '$.id').alias("JOB_ID"),
                        get_json_object(col('PAYLOAD'), '$.title').alias("JOB_TITLE"),
                        get_json_object(col('PAYLOAD'), '$.description').alias("DESCRIPTION"),
                        get_json_object(col('PAYLOAD'), '$.job_type').alias("JOB_TYPE"),
                        get_json_object(col('PAYLOAD'), '$.eligibility_criteria').alias("ELIGIBILITY_CRITERIA"),
                        get_json_object(col('PAYLOAD'), '$.company.id').alias("ORGANIZATION_ID"),
                        get_json_object(col('PAYLOAD'), '$.company.name').alias("ORGANIZATION_NAME"),
                        get_json_object(col('PAYLOAD'), '$.company.description').alias("ABOUT_ORGANIZATION"),
                        get_json_object(col('PAYLOAD'), '$.company.address').alias("COMPANY_ADDR"),
                        get_json_object(col('PAYLOAD'), '$.created_at').cast("date").alias("CREATE_DT"),
                        get_json_object(col('PAYLOAD'), '$.application_deadline').cast("date").alias("EXPIRE_DT"),
                        get_json_object(col('PAYLOAD'), '$.openings').cast("long").alias("NUM_OF_OPENINGS"),
                        get_json_object(col('PAYLOAD'), '$.ctc_min').cast("float").alias("MIN_SALARY"),
                        get_json_object(col('PAYLOAD'), '$.ctc_max').cast("float").alias("MAX_SALARY"),
                        get_min_exp_udf(get_json_object(col('PAYLOAD'), '$.yoe')).alias("MIN_EXP"),
                        get_max_exp_udf(get_json_object(col('PAYLOAD'), '$.yoe')).alias("MAX_EXP"),
                        get_json_object(col('PAYLOAD'), '$.total_applications').cast("int").alias("TOTAL_APPLICATIONS"),
                    ) \
                    .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
                    .withColumn("BD_UPDATE_DT_TM", current_timestamp()) 

# COMMAND ----------

# DBTITLE 1,Merge into target table
joinsaarthi_curated_df \
    .mergeInto(
        target_table,
        joinsaarthi_curated_df.JOB_ID == col(f"{target_table}.JOB_ID")
    ) \
    .whenMatched(
        (joinsaarthi_curated_df.JOB_TITLE != col(f"{target_table}.JOB_TITLE"))
        | (joinsaarthi_curated_df.DESCRIPTION != col(f"{target_table}.DESCRIPTION"))
        | (joinsaarthi_curated_df.JOB_TYPE != col(f"{target_table}.JOB_TYPE"))
        | (joinsaarthi_curated_df.ELIGIBILITY_CRITERIA != col(f"{target_table}.ELIGIBILITY_CRITERIA"))
        | (joinsaarthi_curated_df.ORGANIZATION_ID != col(f"{target_table}.ORGANIZATION_ID"))
        | (joinsaarthi_curated_df.ORGANIZATION_NAME != col(f"{target_table}.ORGANIZATION_NAME"))
        | (joinsaarthi_curated_df.ABOUT_ORGANIZATION != col(f"{target_table}.ABOUT_ORGANIZATION"))
        | (joinsaarthi_curated_df.COMPANY_ADDR != col(f"{target_table}.COMPANY_ADDR"))
        | (joinsaarthi_curated_df.CREATE_DT != col(f"{target_table}.CREATE_DT"))
        | (joinsaarthi_curated_df.EXPIRE_DT != col(f"{target_table}.EXPIRE_DT"))
        | (joinsaarthi_curated_df.NUM_OF_OPENINGS != col(f"{target_table}.NUM_OF_OPENINGS"))
        | (joinsaarthi_curated_df.MIN_SALARY != col(f"{target_table}.MIN_SALARY"))
        | (joinsaarthi_curated_df.MAX_SALARY != col(f"{target_table}.MAX_SALARY"))
        | (joinsaarthi_curated_df.MIN_EXP != col(f"{target_table}.MIN_EXP"))
        | (joinsaarthi_curated_df.MAX_EXP != col(f"{target_table}.MAX_EXP"))
        | (joinsaarthi_curated_df.TOTAL_APPLICATIONS != col(f"{target_table}.TOTAL_APPLICATIONS"))
    ).update(
        {
            'JOB_TITLE': joinsaarthi_curated_df.JOB_TITLE,
            'DESCRIPTION': joinsaarthi_curated_df.DESCRIPTION,
            'JOB_TYPE': joinsaarthi_curated_df.JOB_TYPE,
            'ELIGIBILITY_CRITERIA': joinsaarthi_curated_df.ELIGIBILITY_CRITERIA,
            'ORGANIZATION_ID': joinsaarthi_curated_df.ORGANIZATION_ID,
            'ORGANIZATION_NAME': joinsaarthi_curated_df.ORGANIZATION_NAME,
            'ABOUT_ORGANIZATION': joinsaarthi_curated_df.ABOUT_ORGANIZATION,
            'COMPANY_ADDR': joinsaarthi_curated_df.COMPANY_ADDR,
            'CREATE_DT': joinsaarthi_curated_df.CREATE_DT,
            'EXPIRE_DT': joinsaarthi_curated_df.EXPIRE_DT,
            'NUM_OF_OPENINGS': joinsaarthi_curated_df.NUM_OF_OPENINGS,
            'MIN_SALARY': joinsaarthi_curated_df.MIN_SALARY,
            'MAX_SALARY': joinsaarthi_curated_df.MAX_SALARY,
            'MIN_EXP': joinsaarthi_curated_df.MIN_EXP,
            'MAX_EXP': joinsaarthi_curated_df.MAX_EXP,
            'TOTAL_APPLICATIONS': joinsaarthi_curated_df.TOTAL_APPLICATIONS,
            'BD_UPDATE_DT_TM': joinsaarthi_curated_df.BD_UPDATE_DT_TM
        }
    ) \
    .whenNotMatched().insertAll() \
    .merge()
