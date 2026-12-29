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

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Data quality checks (runs after Silver)
# Checks silver_311_requests against fixed rules, logs every result to dq_results, and stops the pipeline if a FAIL check fails.

# CELL ********************

# ---------- nb_quality_311 | Cell 1: Setup ----------
from pyspark.sql import functions as F
from datetime import datetime, timezone, date

SILVER   = "silver_311_requests"
DQ_TABLE = "dq_results"
RUN_UTC  = datetime.now(timezone.utc).isoformat()
TODAY    = date.today()

KNOWN_STATUSES = ["Closed", "Open", "Duplicate (Closed)", "Duplicate (Open)"]
# KNOWN_STATUSES = ["Closed", "Duplicate (Closed)", "Duplicate (Open)"]   # TEST: "Open" removed on purpose

s = spark.table(SILVER)
total_rows = s.count()
print("Silver rows:", f"{total_rows:,}")

results = []    # each check adds one row here

def record(check, severity, value, rule, passed):
    results.append((RUN_UTC, check, severity, float(value), rule, bool(passed)))
    icon = "✅" if passed else ("❌" if severity == "FAIL" else "⚠️")
    print(f"{icon} {check}: {value:,}  ({rule})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- nb_quality_311 | Cell 2: Run the checks ----------
# 1) Unique IDs
dupes = total_rows - s.select("service_request_id").distinct().count()
record("unique_request_id", "FAIL", dupes, "duplicates = 0", dupes == 0)

# 2) Required fields
missing = s.filter(F.col("service_request_id").isNull() |
                   F.col("requested_date").isNull() |
                   F.col("service_name").isNull()).count()
record("required_fields", "FAIL", missing, "missing = 0", missing == 0)

# 3) Closed before requested
impossible = s.filter(F.col("closed_date") < F.col("requested_date")).count()
record("closed_before_requested", "FAIL", impossible, "count = 0", impossible == 0)

# 4) Future dates
future = s.filter(F.col("requested_date") > F.lit(TODAY)).count()
record("future_requested_date", "FAIL", future, "count = 0", future == 0)

# 5) Unknown statuses
unknown = s.filter(~F.col("status_description").isin(KNOWN_STATUSES)).count()
record("known_statuses", "FAIL", unknown, "unknown = 0", unknown == 0)

# 6) Row count must not drop compared with the last run
prev = None
if spark.catalog.tableExists(DQ_TABLE):
    last = (spark.table(DQ_TABLE).filter("check_name = 'silver_row_count'")
                 .orderBy(F.desc("run_utc")).limit(1).collect())
    prev = last[0]["metric_value"] if last else None
ok = prev is None or total_rows >= prev
record("silver_row_count", "FAIL", total_rows,
       f">= previous run ({int(prev):,})" if prev else "first run", ok)

# 7) Status/date conflicts (warn only)
conflicts = s.filter("status_date_conflict").count()
record("status_date_conflicts", "WARN", conflicts, "known issue, under 1% of rows",
       conflicts < total_rows * 0.01)

# 8) Coordinates roughly inside Calgary (warn only)
outside = s.filter(F.col("latitude").isNotNull() &
                   ~(F.col("latitude").between(50.7, 51.4) &
                     F.col("longitude").between(-114.6, -113.6))).count()
record("coords_inside_calgary", "WARN", outside, "outside = 0", outside == 0)

# 9) Freshness: newest update within 3 days (warn only)
newest = s.agg(F.max("updated_date")).collect()[0][0]
age_days = (TODAY - newest).days
record("data_freshness_days", "WARN", age_days, "<= 3 days old", age_days <= 3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- nb_quality_311 | Cell 3: Save results + stop on failure ----------
cols = ["run_utc", "check_name", "severity", "metric_value", "rule", "passed"]
df = spark.createDataFrame(results, cols)
df.write.mode("append").format("delta").saveAsTable(DQ_TABLE)

display(df)

failed = [r[1] for r in results if r[2] == "FAIL" and not r[5]]
if failed:
    raise Exception(f"DATA QUALITY FAILED: {failed}. Pipeline stopped before Gold.")
print("✅ All FAIL checks passed. Safe to build Gold.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
