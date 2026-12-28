# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "613e7a13-365f-42b0-ae1a-a64a13e7d28b",
# META       "default_lakehouse_name": "lh_311",
# META       "default_lakehouse_workspace_id": "093b6ca9-b4d7-4291-8184-5cad2bb50963",
# META       "known_lakehouses": [
# META         {
# META           "id": "613e7a13-365f-42b0-ae1a-a64a13e7d28b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# # Bronze: initial load (run once)
# Loads Calgary 311 requests from 2023 onward into Files/bronze/calgary_311/initial and sets the first watermark.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Cell 1: Settings ----------
import requests, json, time
from datetime import datetime, timezone

DATASET_ID  = "iahh-g8bj"                                   # Calgary 311 Service Requests
BASE_URL    = f"https://data.calgary.ca/resource/{DATASET_ID}.json"
START_DATE  = "2023-01-01T00:00:00"                         # only load 2023 onward
PAGE_SIZE   = 50000                                         # rows per API call
BRONZE_PATH = "/lakehouse/default/Files/bronze/calgary_311/initial"
TOKEN_PATH  = "/lakehouse/default/Files/config/calgary_token.txt"

print("Settings loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Cell 2: Read token + quick API check ----------
USE_TOKEN = True                                # token works now

HEADERS = {}
if USE_TOKEN:
    with open(TOKEN_PATH, encoding="utf-8-sig") as f:
        HEADERS = {"X-App-Token": f.read().strip()}   # never printed

# 1) How many rows will the initial load fetch?
count_params = {"$select": "count(*)", "$where": f"requested_date >= '{START_DATE}'"}
r = requests.get(BASE_URL, headers=HEADERS, params=count_params, timeout=180)
print("Status:", r.status_code)
print("Rows since 2023:", r.json())

# 2) Sample 2 rows from ONE recent day (small window = fast)
sample_params = {
    "$where": "requested_date >= '2026-12-01T00:00:00' AND requested_date < '2026-12-02T00:00:00'",
    "$limit": 2,
}
r = requests.get(BASE_URL, headers=HEADERS, params=sample_params, timeout=180)
print(json.dumps(r.json(), indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Diagnose the token (prints NO secret) ----------
print("Length:", len(APP_TOKEN))
print("Starts with hidden BOM:", APP_TOKEN.startswith("\ufeff"))
print("Contains '=':", "=" in APP_TOKEN)
print("Contains space:", " " in APP_TOKEN)
print("Contains quotes:", '"' in APP_TOKEN or "'" in APP_TOKEN)

# Does the API work with no token at all?
r = requests.get(BASE_URL, params={"$limit": 1}, timeout=60)
print("No-token test status:", r.status_code)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Cell 3: Initial load, month by month -> Bronze ----------
import os
from datetime import date

run_id  = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
out_dir = f"{BRONZE_PATH}/load_{run_id}"
os.makedirs(out_dir, exist_ok=True)

def next_month(d):
    return date(d.year + 1, 1, 1) if d.month == 12 else date(d.year, d.month + 1, 1)

def get_page(where, offset, max_retries=5):
    """Fetch one page for a date window; retry with growing waits on failure."""
    params = {"$where": where, "$order": ":id", "$limit": PAGE_SIZE, "$offset": offset}
    for attempt in range(1, max_retries + 1):
        try:
            r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=300)
            if r.status_code == 200:
                return r.json()
            print(f"    status {r.status_code}, retry {attempt}")
        except requests.exceptions.RequestException as e:
            print(f"    {type(e).__name__}, retry {attempt}")
        time.sleep(2 ** attempt)            # waits 2, 4, 8, 16, 32 seconds
    raise RuntimeError(f"Failed: {where} offset {offset}")

today = datetime.now(timezone.utc).date()
month = date(2023, 1, 1)
total_rows, max_updated = 0, None

while month <= today:
    end   = next_month(month)
    where = f"requested_date >= '{month}T00:00:00' AND requested_date < '{end}T00:00:00'"
    offset, month_rows = 0, 0

    while True:
        rows = get_page(where, offset)
        if not rows:
            break
        part = offset // PAGE_SIZE + 1
        with open(f"{out_dir}/{month:%Y_%m}_part{part:02d}.json", "w") as f:
            json.dump(rows, f)              # raw and unchanged = Bronze
        month_rows += len(rows)

        page_max = max((r.get("updated_date", "") for r in rows), default="")
        if page_max and (max_updated is None or page_max > max_updated):
            max_updated = page_max          # newest updated_date seen = watermark

        if len(rows) < PAGE_SIZE:           # last page for this month
            break
        offset += PAGE_SIZE
        time.sleep(1)

    total_rows += month_rows
    print(f"{month:%Y-%m}: {month_rows:,} rows  (total {total_rows:,})")
    month = end
    time.sleep(1)

print("\nDONE")
print("Total rows:", f"{total_rows:,}", "| API count was 2,036,517")
print("Newest updated_date (watermark):", max_updated)
print("Saved to:", out_dir)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Cell 4: Save watermark + load log (initial load) ----------
from pyspark.sql import Row

run_info = Row(
    source      = "calgary_311",
    run_type    = "initial",
    run_utc     = datetime.now(timezone.utc).isoformat(),
    rows_loaded = total_rows,
    watermark   = max_updated,
    bronze_path = out_dir.replace("/lakehouse/default/", ""),
)
df = spark.createDataFrame([run_info])

df.select("source", "watermark", "run_utc") \
  .write.mode("overwrite").format("delta").saveAsTable("etl_watermark")
df.write.mode("append").format("delta").saveAsTable("etl_load_log")

display(spark.table("etl_watermark"))
display(spark.table("etl_load_log"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
