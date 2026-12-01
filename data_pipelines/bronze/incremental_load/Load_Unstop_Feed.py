# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC ## Load_Unstop_Feed
# MAGIC
# MAGIC | Metadata | Detail |
# MAGIC |-----------------------|----------------------|
# MAGIC | **Created By**        | Sahithi Gudivada      |
# MAGIC | **Business Logic By** | Yateesh Chandra      |
# MAGIC | **Load Strategy**     | Append               |
# MAGIC | **Source**            | Unstop API             |
# MAGIC | **Target**            | jobsintel.bronze.raw_unstop_jobs |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### History
# MAGIC
# MAGIC | Date         | Modified By      | Change Log             |
# MAGIC |--------------|------------------|------------------------|
# MAGIC | June 12th 2026| Sahithi Gudivada  | Created Initial Version|
# MAGIC | November 5th 2026| Sahithi Gudivada  | Migrated Catalog and store entire raw payload|

# COMMAND ----------

# DBTITLE 1,Import Libraries
import requests
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Initialize Variables
# Define the URL
URL = "https://unstop.com/api/public/opportunity/search-result?opportunity=jobs&per_page=30&roles=software-development%2Cfull-stack-development"

# Define the headers
headers = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    )
}

# Pagination settings: fetch up to 19 pages, BATCH_SIZE pages fetched in parallel at a time
MAX_PAGES = 19
BATCH_SIZE = 5

# COMMAND ----------

# DBTITLE 1,Define a Function to Fetch One Page from the Unstop API
import time
from concurrent.futures import ThreadPoolExecutor

def fetch_unstop_page(page_num, max_retries = 3):
    """Fetch one page of Unstop job results, returning (page_num, list of JSON payloads)."""
    for attempt in range(max_retries):
        try:
            response = requests.get(URL + f"&page={page_num}", headers = headers, timeout = 90)

            if response.status_code == 200:
                jobs_list = response.json()["data"]["data"]
                return page_num, [json.dumps(payload) for payload in jobs_list]

            # Back off and retry on rate limiting or transient server errors
            if response.status_code in (429, 500, 502, 503, 504) and attempt < max_retries - 1:
                time.sleep(2 ** attempt)
                continue

            raise Exception(f"API Error : {response.status_code} on page {page_num}")

        except requests.RequestException:
            # Retry on network-level failures (timeout, connection reset)
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)
                continue
            raise

# COMMAND ----------

# DBTITLE 1,Fetch All Pages in Parallel Batches
# Fetch pages in parallel batches; stop early once a page comes back empty
payload_list = []
page = 1
stop_fetching = False

while page <= MAX_PAGES and not stop_fetching:
    # Clamp the batch end without built-in min() - it is shadowed by
    # pyspark.sql.functions.min from the star import in the libraries cell
    batch_end = page + BATCH_SIZE
    if batch_end > MAX_PAGES + 1:
        batch_end = MAX_PAGES + 1
    batch = range(page, batch_end)
    with ThreadPoolExecutor(max_workers = BATCH_SIZE) as executor:
        # executor.map preserves page order; an empty page means no more data exists
        for page_num, payloads in executor.map(fetch_unstop_page, batch):
            if payloads:
                payload_list.extend(payloads)
            else:
                stop_fetching = True

    page += BATCH_SIZE

print(f"Captured {len(payload_list)} job payloads from {page - 1} pages")

# COMMAND ----------

# DBTITLE 1,Reading the data into Dataframe
unstop_df = spark.createDataFrame(payload_list, schema = ['PAYLOAD']) \
            .withColumn("BD_CREATE_DT_TM", current_timestamp()) \
            .withColumn("BD_UPDATE_DT_TM", current_timestamp())

# COMMAND ----------

# DBTITLE 1,Appending the data into Target Table
unstop_df.write.mode("append").saveAsTable("ultra_jobsintel.bronze.raw_unstop_jobs")
