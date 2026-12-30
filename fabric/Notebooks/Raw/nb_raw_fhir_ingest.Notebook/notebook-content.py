# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7c72e76f-6eae-44a9-abab-f40729d1c329",
# META       "default_lakehouse_name": "lh_fhir",
# META       "default_lakehouse_workspace_id": "802c40d0-a48e-47d7-8d09-4a6bbabc89b8",
# META       "known_lakehouses": [
# META         {
# META           "id": "7c72e76f-6eae-44a9-abab-f40729d1c329"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

SOURCE = "smart"
RESOURCE = "Condition"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import os
import time
import requests
import duckdb
from datetime import datetime, timezone
from deltalake import DeltaTable


RETRY_STATUS = [429, 500, 502, 503, 504]
WAITS = [10, 30, 60]

print("Ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

lakehouse = notebookutils.lakehouse.get("lh_fhir")
TABLES = f"abfss://{lakehouse.workspaceId}@onelake.dfs.fabric.microsoft.com/{lakehouse.id}/Tables"
storage_opts = {
    "bearer_token": notebookutils.credentials.getToken("storage"),
    "use_fabric_endpoint": "true",
}

config_df = DeltaTable(f"{TABLES}/control/config", storage_options=storage_opts).to_pandas()

rows = duckdb.sql(f"""
    SELECT * FROM config_df
    WHERE source = '{SOURCE}' AND resource = '{RESOURCE}' AND is_active = true
""").df()

if len(rows) != 1:
    raise RuntimeError(f"Expected 1 config row, found {len(rows)}")

config = rows.iloc[0]
print(config["base_url"], config["page_size"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def get_page(url, params=None):
    for attempt in range(len(WAITS) + 1):
        if attempt > 0:
            time.sleep(WAITS[attempt - 1])
        try:
            response = requests.get(url, params=params, timeout=(10, 120))
        except requests.exceptions.RequestException as error:
            last_error = type(error).__name__
            continue
        if response.status_code == 200:
            return response
        last_error = f"HTTP {response.status_code}"
        if response.status_code not in RETRY_STATUS:
            break
    raise RuntimeError(f"{RESOURCE}: page failed, last error: {last_error}")


def get_next_url(bundle):
    for link in bundle.get("link", []):
        if link["relation"] == "next":
            return link["url"]
    return None

print("Helpers ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

from datetime import timedelta

watermark_df = DeltaTable(f"{TABLES}/control/watermark", storage_options=storage_opts).to_pandas()

saved = duckdb.sql(f"""
    SELECT watermark FROM watermark_df
    WHERE source = '{SOURCE}' AND resource = '{RESOURCE}'
""").df()

run_start = datetime.now(timezone.utc)

if len(saved) == 0:
    start = config["first_start"]
else:
    bookmark = datetime.fromisoformat(saved.iloc[0]["watermark"])
    overlap = timedelta(minutes=int(config["overlap_minutes"]))
    start = (bookmark - overlap).strftime("%Y-%m-%dT%H:%M:%SZ")

end = run_start.strftime("%Y-%m-%dT%H:%M:%SZ")

print("Window:", start, "to", end)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

run_id = run_start.strftime("run_%Y%m%d_%H%M%S")
load_date = run_start.strftime("%Y-%m-%d")
folder = f"/lakehouse/default/Files/raw/{SOURCE}/{RESOURCE.lower()}/{load_date}/{run_id}"
api_url = f"{config['base_url']}/{RESOURCE}"

stats = {"records_expected": 0, "records_saved": 0, "pages_saved": 0}

def write_log(status, error_message=""):
    row = pd.DataFrame([{
        "run_id": run_id,
        "source": SOURCE,
        "resource": RESOURCE,
        "status": status,
        "window_start": start,
        "window_end": end,
        "records_expected": stats["records_expected"],
        "records_saved": stats["records_saved"],
        "pages_saved": stats["pages_saved"],
        "api_url": api_url,
        "raw_folder": folder,
        "started_at": run_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "finished_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "error_message": error_message[:500],
    }])
    write_deltalake(f"{TABLES}/log/raw_log", row, mode="append", storage_options=storage_opts)
    print("Log written:", status)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def load_pages():
    os.makedirs(folder, exist_ok=True)
    window = {"_lastUpdated": [f"ge{start}", f"lt{end}"], "_format": "json"}

    stats["records_expected"] = get_page(api_url, {**window, "_summary": "count"}).json()["total"]
    print("Records expected:", stats["records_expected"])

    url = api_url
    params = {**window, "_count": int(config["page_size"])}
    seen_urls = set()

    while url:
        if url in seen_urls:
            raise RuntimeError("Page address repeated")
        seen_urls.add(url)

        response = get_page(url, params)
        page_number = stats["pages_saved"] + 1

        with open(f"{folder}/page_{page_number:04d}.json", "wb") as file:
            file.write(response.content)

        bundle = response.json()
        stats["pages_saved"] = page_number
        stats["records_saved"] += len(bundle.get("entry", []))
        print(f"Saved page {page_number}: {stats['records_saved']} of {stats['records_expected']}")

        url = get_next_url(bundle)
        params = None

    if stats["records_saved"] < stats["records_expected"]:
        raise RuntimeError(f"Incomplete: saved {stats['records_saved']} of {stats['records_expected']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def save_watermark():
    new_watermark = pd.DataFrame([{
        "source": SOURCE,
        "resource": RESOURCE,
        "watermark": end,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }])
    table = DeltaTable(f"{TABLES}/control/watermark", storage_options=storage_opts)
    (
        table.merge(
            source=pa.Table.from_pandas(new_watermark, preserve_index=False),
            predicate="t.source = s.source AND t.resource = s.resource",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )
    print("Watermark saved:", end)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

try:
    load_pages()
except Exception as error:
    write_log("failed", str(error))
    raise

write_log("success")
save_watermark()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
