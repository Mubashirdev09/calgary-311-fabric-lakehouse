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

# # Bronze: incremental load (run daily)
# Reads the watermark, fetches rows updated since then into Files/bronze/calgary_311/incremental, and moves the watermark forward.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 1: Settings + token
import requests, json, time, os
from datetime import datetime, timezone

DATASET_ID = "iahh-g8bj"
BASE_URL   = f"https://data.calgary.ca/resource/{DATASET_ID}.json"
PAGE_SIZE  = 50000
INC_ROOT   = "/lakehouse/default/Files/bronze/calgary_311/incremental"
TOKEN_PATH = "/lakehouse/default/Files/config/calgary_token.txt"

with open(TOKEN_PATH, encoding="utf-8-sig") as f:
    HEADERS = {"X-App-Token": f.read().strip()}

print("Settings loaded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: Read the watermark
wm = (spark.table("etl_watermark")
           .filter("source = 'calgary_311'")
           .collect()[0]["watermark"])
print("Last watermark:", wm)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: Fetch rows updated since the watermark
run_id  = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
out_dir = f"{INC_ROOT}/run_{run_id}"
os.makedirs(out_dir, exist_ok=True)

where = f"updated_date >= '{wm}'"

def get_page(offset, max_retries=5):
    params = {"$where": where, "$order": ":id", "$limit": PAGE_SIZE, "$offset": offset}
    for attempt in range(1, max_retries + 1):
        try:
            r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=300)
            if r.status_code == 200:
                return r.json()
            print(f"  status {r.status_code}, retry {attempt}")
        except requests.exceptions.RequestException as e:
            print(f"  {type(e).__name__}, retry {attempt}")
        time.sleep(2 ** attempt)
    raise RuntimeError(f"Failed at offset {offset}")

offset, part, total_rows, new_wm = 0, 0, 0, wm

while True:
    rows = get_page(offset)
    if not rows:
        break
    part += 1
    with open(f"{out_dir}/part{part:03d}.json", "w") as f:
        json.dump(rows, f)
    total_rows += len(rows)
    page_max = max((r.get("updated_date", "") for r in rows), default="")
    if page_max > new_wm:
        new_wm = page_max
    print(f"Part {part}: {len(rows):,} rows (total {total_rows:,})")
    if len(rows) < PAGE_SIZE:
        break
    offset += PAGE_SIZE
    time.sleep(1)

print("\nRows fetched:", f"{total_rows:,}")
print("Old watermark:", wm, "| New watermark:", new_wm)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Save the new watermark + log
from pyspark.sql import Row

run_info = Row(
    source      = "calgary_311",
    run_type    = "incremental",
    run_utc     = datetime.now(timezone.utc).isoformat(),
    rows_loaded = total_rows,
    watermark   = new_wm,
    bronze_path = out_dir.replace("/lakehouse/default/", ""),
)
df = spark.createDataFrame([run_info])

if total_rows > 0:
    df.select("source", "watermark", "run_utc") \
      .write.mode("overwrite").format("delta").saveAsTable("etl_watermark")

df.write.mode("append").format("delta").saveAsTable("etl_load_log")

display(spark.table("etl_load_log").orderBy("run_utc"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
