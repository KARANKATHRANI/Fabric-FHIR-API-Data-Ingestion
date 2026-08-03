# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "875f1a2f-e7fc-4710-a356-0c53de3f78fa",
# META       "default_lakehouse_name": "Bronze",
# META       "default_lakehouse_workspace_id": "b7e9d7c1-7d2c-4ed0-81bb-142957a544a4",
# META       "known_lakehouses": [
# META         {
# META           "id": "875f1a2f-e7fc-4710-a356-0c53de3f78fa"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import requests
import json
import time
from datetime import datetime
from notebookutils import mssparkutils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

BASE_URL = "https://hapi.fhir.org/baseR4"

RESOURCES = [
    "Patient",
    "Encounter",
    "Observation",
    "Condition"
]

PAGE_SIZE = 100

RAW_FOLDER = "Files/Raw"

WATERMARK_FOLDER = "Files/Metadata"
WATERMARK_FILE = f"{WATERMARK_FOLDER}/watermark.json"

REQUEST_TIMEOUT = 60

LOAD_TIME = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
CURRENT_TIMESTAMP = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if not mssparkutils.fs.exists(RAW_FOLDER):
    mssparkutils.fs.mkdirs(RAW_FOLDER)

if not mssparkutils.fs.exists(WATERMARK_FOLDER):
    mssparkutils.fs.mkdirs(WATERMARK_FOLDER)

for resource in RESOURCES:

    folder = f"{RAW_FOLDER}/{resource}"

    if not mssparkutils.fs.exists(folder):
        mssparkutils.fs.mkdirs(folder)

print("Folders Ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_last_watermark():

    if not mssparkutils.fs.exists(WATERMARK_FILE):

        print("First Run Detected")

        return "1900-01-01T00:00:00Z"

    data = mssparkutils.fs.head(WATERMARK_FILE)

    watermark = json.loads(data)

    print("Last Watermark :", watermark["last_load"])

    return watermark["last_load"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def update_watermark():

    watermark = {
        "last_load": CURRENT_TIMESTAMP
    }

    mssparkutils.fs.put(
        WATERMARK_FILE,
        json.dumps(watermark, indent=4),
        True
    )

    print("Watermark Updated")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

LAST_LOAD = get_last_watermark()

def build_url(resource):

    return (
        f"{BASE_URL}/{resource}"
        f"?_count={PAGE_SIZE}"
        f"&_lastUpdated=gt{LAST_LOAD}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def download_pages(url):

    pages = []
    page = 1

    while url:

        print(f"Downloading Page {page}")

        retry = 3

        while retry > 0:

            try:

                response = requests.get(
                    url,
                    timeout=REQUEST_TIMEOUT
                )

                response.raise_for_status()

                data = response.json()

                break

            except Exception as ex:

                retry -= 1

                print(ex)

                time.sleep(5)

        else:
            raise Exception("API Failed after 3 retries")

        pages.append(data)

        next_url = None

        if "link" in data:

            for link in data["link"]:

                if link["relation"] == "next":

                    next_url = link["url"]   # <-- Fixed here
                    break

        url = next_url
        page += 1

    return pages

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def save_json(resource, pages):
    if len(pages) == 0:
        print(f"No New Data for {resource}")
        return
    for i, page in enumerate(pages, 1):
        filename = (
            f"{RAW_FOLDER}/{resource}/"
            f"{resource.lower()}_{LOAD_TIME}_{i}.json"
        )
        mssparkutils.fs.put(
            filename,
            json.dumps(page, indent=4),
            True
        )

    print(f"{resource} Saved ({len(pages)} Pages)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for resource in RESOURCES:
    print("=" * 70)
    print(f"Processing {resource}")
    url = build_url(resource)
    pages = download_pages(url)
    save_json(resource, pages)

update_watermark()

print("Incremental Load Completed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    mssparkutils.fs.ls(RAW_FOLDER)
)

print("Current Watermark")

print(mssparkutils.fs.head(WATERMARK_FILE))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
