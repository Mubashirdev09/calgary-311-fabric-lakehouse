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
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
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

# # nb_gold_311: Build the Gold star schema
# 
# **Input:** `silver_311_requests` (clean, one row per request)
# **Output:** 1 fact table + 5 dimension tables for Power BI (Direct Lake)
# 
# | Table | Grain (one row =) |
# |---|---|
# | `fact_requests` | one 311 service request |
# | `dim_service` | one service + responsible department |
# | `dim_community` | one community |
# | `dim_status` | one status label |
# | `dim_source` | one reporting channel |
# | `dim_date` | one calendar day |
# 
# **Design choices**
# - **Full rebuild each run:** Silver already handles deduplication and MERGE, and 2M rows rebuild in seconds, so Gold can never drift from Silver.
# - **Hash surrogate keys (`xxhash64`):** the same value always produces the same key, so keys stay stable across runs without lookup tables.
# - **Unknown members:** blank values become "Unknown", so no request disappears from Power BI charts.
# 
# **Runs after:** `nb_quality_311` passes (pipeline stops before this notebook if a FAIL check fails).

# MARKDOWN ********************

# ## Step 1: Read Silver and fill in blanks
# About 137K requests have no community. Profiling showed these are services
# not tied to a place (transit lost property, program registrations, venue
# bookings, HR enquiries), so they are labelled "No location" rather than
# "Unknown". Other blank text fields become "Unknown" as a safety net, so no
# request vanishes from a Power BI chart.
# 
# `make_key()` turns text into a fixed number (hash). The same text always
# gives the same key, which is how the fact table links to each dimension.

# CELL ********************

# ---------- Cell 1: Read Silver and fill in blanks ----------
from pyspark.sql import functions as F

s = spark.table("silver_311_requests")

# Blank community = request not tied to a place (lost property, bookings, HR...)
# Other blanks become "Unknown" as a safety net, so no request disappears from charts
g = (s
    .withColumn("comm_code",          F.coalesce("comm_code",          F.lit("UNK")))
    .withColumn("comm_name",          F.coalesce("comm_name",          F.lit("No location")))
    .withColumn("source",             F.coalesce("source",             F.lit("Unknown")))
    .withColumn("agency_responsible", F.coalesce("agency_responsible", F.lit("Unknown")))
    .withColumn("service_category",   F.coalesce("service_category",   F.lit("Unknown")))
)

# Key maker: same text in -> same number out, every run
def make_key(*cols):
    return F.xxhash64(*[F.col(c) for c in cols])

print(f"Silver rows: {g.count():,}")
print(f"No location: {g.filter(F.col('comm_name') == 'No location').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Profiling: what are the "No location" requests?
# Top 10 services with no community. Result: transit lost property, business
# feedback, recreation registrations, venue bookings and HR enquiries. These
# are not tied to a place, which is why they are labelled "No location".


# CELL ********************

# display(g.filter("comm_name = 'Unknown'")
#          .groupBy("agency_responsible", "service_name")
#          .count()
#          .orderBy(F.desc("count"))
#          .limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Build the dimension tables
# Each dimension holds the distinct descriptive values once, with a hash key.
# - `dim_service`: service name, category and department (key = service + department)
# - `dim_community`: community code and name (key = code + name)
# - `dim_status`: status label, its group, and whether it counts as open
# - `dim_source`: how the request was reported (App, Phone, Web, Other)
# 
# Each table is overwritten on every run. A check confirms every key is unique,
# because a duplicate key would double-count requests in Power BI.

# CELL ********************

# ---------- Cell 2: Build dimension tables ----------
def save(df, name, key):
    df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(name)
    rows = df.count()
    keys = df.select(key).distinct().count()
    print(f"{'✅' if rows == keys else '❌'} {name}: {rows:,} rows, {keys:,} unique keys")

dim_service = (g.select("service_name", "service_category", "agency_responsible").distinct()
    .withColumn("service_key", make_key("service_name", "agency_responsible"))
    .select("service_key", "service_name", "service_category", "agency_responsible"))

dim_community = (g.select("comm_code", "comm_name").distinct()
    .withColumn("community_key", make_key("comm_code", "comm_name"))
    .select("community_key", "comm_code", "comm_name"))

dim_status = (g.select("status_description", "status_group", "is_open").distinct()
    .withColumn("status_key", make_key("status_description"))
    .select("status_key", "status_description", "status_group", "is_open"))

dim_source = (g.select("source").distinct()
    .withColumn("source_key", make_key("source"))
    .select("source_key", "source"))

save(dim_service,   "dim_service",   "service_key")
save(dim_community, "dim_community", "community_key")
save(dim_status,    "dim_status",    "status_key")
save(dim_source,    "dim_source",    "source_key")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3: Build the calendar (dim_date)
# Generated, not taken from Silver, so every day exists even if it had no
# requests. This keeps trend lines continuous and lets Power BI do time
# comparisons (month over month, year over year).
# 
# - Range: 2023-01-01 to the end of next year, so it extends automatically as new data arrives.
# - `date_key` is a readable number like 20261226 (not a hash), the usual standard for date dimensions.

# CELL ********************

# ---------- Cell 3: Build the calendar (dim_date) ----------
from datetime import date

START = "2023-01-01"
END   = f"{date.today().year + 1}-12-31"     # end of next year, moves forward on its own

dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{START}'), to_date('{END}'), interval 1 day)) AS date")
    .withColumn("date_key",        F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year",            F.year("date"))
    .withColumn("quarter",         F.concat(F.lit("Q"), F.quarter("date")))
    .withColumn("month_num",       F.month("date"))
    .withColumn("month_name",      F.date_format("date", "MMMM"))
    .withColumn("month_short",     F.date_format("date", "MMM"))
    .withColumn("year_month",      F.date_format("date", "yyyy-MM"))
    .withColumn("day_of_week_num", ((F.dayofweek("date") + 5) % 7) + 1)   # Monday = 1 ... Sunday = 7
    .withColumn("day_name",        F.date_format("date", "EEEE"))
    .withColumn("is_weekend",      F.dayofweek("date").isin(1, 7))
    .select("date_key", "date", "year", "quarter", "month_num", "month_name",
            "month_short", "year_month", "day_of_week_num", "day_name", "is_weekend"))

save(dim_date, "dim_date", "date_key")
print(f"Calendar: {START} to {END}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4: Build the fact table (fact_requests)
# **Grain: one row = one 311 service request.**
# 
# The fact table holds only keys (links to the dimensions), dates and numbers.
# Descriptive text lives in the dimensions, which keeps this table narrow and fast.
# 
# - Service, community, status and source keys are made with the same `make_key()`
#   rules as the dimensions, so every row links to exactly one dimension row.
# - Three date keys (requested, updated, closed) all link to `dim_date`.
#   Closed requests have a `closed_date_key`, open requests leave it blank.
# - `resolution_days` is the main measure (closed requests only).

# CELL ********************

# ---------- Cell 4: Build the fact table ----------
def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")

fact_requests = g.select(
    # the request itself
    "service_request_id",

    # date links -> dim_date
    date_key("requested_date").alias("requested_date_key"),
    date_key("updated_date").alias("updated_date_key"),
    date_key("closed_date").alias("closed_date_key"),

    # links to the other dims (same rules as Cell 2)
    make_key("service_name", "agency_responsible").alias("service_key"),
    make_key("comm_code", "comm_name").alias("community_key"),
    make_key("status_description").alias("status_key"),
    make_key("source").alias("source_key"),

    # numbers and flags
    "resolution_days",
    "is_duplicate_report",
    "status_date_conflict",
    "latitude",
    "longitude",

    # when Gold was built
    F.current_timestamp().alias("_gold_loaded_utc"),
)

save(fact_requests, "fact_requests", "service_request_id")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Verify the star schema
# 1. **Row count:** fact_requests must equal Silver (no requests lost or duplicated).
# 2. **No broken links:** every key in the fact table must find its row in the
#    matching dimension. A broken link shows up as a blank bar in Power BI.
# 3. **Demo query:** joins the fact to a dimension to prove the star works end to end.
# 
# The notebook stops with an error if any check fails.

# CELL ********************

# ---------- Cell 5: Verify the star schema ----------
fact = spark.table("fact_requests")
problems = []

# 1) Row count: Gold must match Silver
fact_rows   = fact.count()
silver_rows = spark.table("silver_311_requests").count()
ok = fact_rows == silver_rows
print(f"{'✅' if ok else '❌'} row count: fact {fact_rows:,} vs silver {silver_rows:,}")
if not ok: problems.append("row_count")

# 2) Broken links: fact keys with no match in their dimension
links = [
    ("service_key",        "dim_service",   "service_key"),
    ("community_key",      "dim_community", "community_key"),
    ("status_key",         "dim_status",    "status_key"),
    ("source_key",         "dim_source",    "source_key"),
    ("requested_date_key", "dim_date",      "date_key"),
    ("updated_date_key",   "dim_date",      "date_key"),
    ("closed_date_key",    "dim_date",      "date_key"),
]
for fk, dim, pk in links:
    d = spark.table(dim).select(F.col(pk).alias(fk))
    broken = fact.filter(F.col(fk).isNotNull()).join(d, fk, "left_anti").count()
    print(f"{'✅' if broken == 0 else '❌'} {fk} -> {dim}: {broken:,} broken links")
    if broken > 0: problems.append(fk)

# 3) Every request must have a requested date
no_date = fact.filter(F.col("requested_date_key").isNull()).count()
print(f"{'✅' if no_date == 0 else '❌'} missing requested_date_key: {no_date:,}")
if no_date > 0: problems.append("requested_date_key_null")

if problems:
    raise Exception(f"GOLD CHECK FAILED: {problems}")
print("\n✅ Star schema verified. Ready for Power BI.")

# 4) Demo: the star in action (top 10 departments by closed requests)
display(fact.join(spark.table("dim_service"), "service_key")
    .filter("resolution_days IS NOT NULL")
    .groupBy("agency_responsible")
    .agg(F.count("*").alias("closed_requests"),
         F.round(F.avg("resolution_days"), 1).alias("avg_days"),
         F.percentile_approx("resolution_days", 0.5).alias("median_days"))
    .orderBy(F.desc("closed_requests"))
    .limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
