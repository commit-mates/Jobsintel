# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC ## Load_JobCliff_Feed
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Append               |
# MAGIC | **Source**            | JobCliff API             |
# MAGIC | **Target**            | jobsintel.bronze.raw_jobcliff_jobs |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | June 15th 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC | November 5th 2026| Sahithi Gudivada  | Migrated Catalog and store entire raw payload|

# COMMAND ----------

# DBTITLE 1,Import Libraries
import requests
import json
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Initialize Variables
# Define the URL
URL = "https://api.jobcliff.com/api/employees/jobs/jobs/"

# Define the headers
headers = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    )
}

# Reuse a single HTTP session (connection pooling) for all API calls
session = requests.Session()

# COMMAND ----------

# DBTITLE 1,Fetch Job Cliff Jobs through API
def fetch_jobcliff_jobs(url, num = 1):
    response = session.get(url + f"listing?page={num}&limit=50&profile=it",
                           headers=headers,
                           timeout=90)

    if response.status_code != 200:
        raise Exception(f"API Error : {response.status_code}")

    # Return only this page's job ids (no global accumulation)
    return [row["id"] for row in response.json()["data"]]

# COMMAND ----------

# DBTITLE 1,Fetch the detailed job information
def fetch_job_detail(url, job_id):
    response = session.get(url + str(job_id),
                          headers=headers,
                          timeout=90)

    if response.status_code != 200:
        raise Exception(f"API Error for job {job_id} : {response.status_code}")

    payload = response.json()['job']
    payload["application_url"] = 'https://www.jobcliff.com/job-detail/' + str(payload['id'])
    return json.dumps(payload)

# COMMAND ----------

# DBTITLE 1,Call the Function
# As per the requirement, we are targetting to capture around 60 jobs
# Collect ids page by page, de-duplicating while preserving order
jobs = []
seen = set()
for n in range(1, 10, 1):
    page_ids = fetch_jobcliff_jobs(URL, n)

    # Stop pagination when the page returns no data
    if not page_ids:
        print(f"No data on page {n} - stopping pagination")
        break

    for job_id in page_ids:
        if job_id not in seen:
            seen.add(job_id)
            jobs.append(job_id)

print(f"Collected {len(jobs)} unique job ids")

# COMMAND ----------

# DBTITLE 1,Fetch the detailed job information
# Fetch job details concurrently (result order matches the order of job ids)
with ThreadPoolExecutor(max_workers=8) as executor:
    val = list(executor.map(lambda job_id: fetch_job_detail(URL, job_id), jobs))

# COMMAND ----------

# DBTITLE 1,Reading the data into Dataframe
jobcliff_df = spark.createDataFrame(val,schema = ['PAYLOAD']) \
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

# DBTITLE 1,Appending the data into Target Table
jobcliff_df.write.mode("append").saveAsTable("ultra_jobsintel.bronze.raw_jobcliff_jobs")
