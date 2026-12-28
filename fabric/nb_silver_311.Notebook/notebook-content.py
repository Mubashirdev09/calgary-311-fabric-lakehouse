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

# MARKDOWN ********************

# # Silver: clean + MERGE
# Reads all Bronze JSON, cleans and enriches it, and MERGEs into silver_311_requests on service_request_id.

# CELL ********************

# ---------- nb_silver_311 | Cell 1: Read Bronze with explicit schema ----------
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql import functions as F

BRONZE_INITIAL     = "Files/bronze/calgary_311/initial/*/*.json"
BRONZE_INCREMENTAL = "Files/bronze/calgary_311/incremental/*/*.json"

# Read every field as text first; we convert types in Cell 2
bronze_schema = StructType([
    StructField("service_request_id", StringType()),
    StructField("requested_date",     StringType()),
    StructField("updated_date",       StringType()),
    StructField("closed_date",        StringType()),
    StructField("status_description", StringType()),
    StructField("source",             StringType()),
    StructField("service_name",       StringType()),
    StructField("agency_responsible", StringType()),
    StructField("address",            StringType()),
    StructField("comm_code",          StringType()),
    StructField("comm_name",          StringType()),
    StructField("location_type",      StringType()),
    StructField("longitude",          StringType()),
    StructField("latitude",           StringType()),
])

bronze_df = (spark.read
                  .schema(bronze_schema)
                  .option("multiLine", True)          # each file is one big JSON list
                  .json([BRONZE_INITIAL, BRONZE_INCREMENTAL])
                  .withColumn("_source_file", F.input_file_name()))

print("Bronze rows read:", f"{bronze_df.count():,}")
display(bronze_df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- nb_silver_311 | Cell 2: Explore values before cleaning ----------
# 1) Which statuses, sources and location types exist, and how many of each?
for col in ["status_description", "source", "location_type"]:
    print(f"=== {col} ===")
    display(bronze_df.groupBy(col).count().orderBy(F.desc("count")))

# 2) Does a closed_date exist for each status?
display(
    bronze_df.groupBy("status_description",
                      F.col("closed_date").isNull().alias("closed_date_missing"))
             .count()
             .orderBy("status_description")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- nb_silver_311 | Cell 3: Clean + enrich ----------
TEXT_COLS = ["status_description", "source", "service_name", "agency_responsible",
             "address", "comm_code", "comm_name", "location_type"]

clean_df = bronze_df.withColumn("service_request_id", F.trim("service_request_id"))

# 1) Text: trim spaces, and turn empty text into NULL
for c in TEXT_COLS:
    clean_df = clean_df.withColumn(
        c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))

# 2) Dates: "2026-12-01T00:00:00.000" -> real date
for c in ["requested_date", "updated_date", "closed_date"]:
    clean_df = clean_df.withColumn(c, F.to_date(F.substring(c, 1, 10)))

# 3) Coordinates: text -> numbers
clean_df = (clean_df
    .withColumn("longitude", F.col("longitude").cast("double"))
    .withColumn("latitude",  F.col("latitude").cast("double")))

# 4) New columns (based on what we found in Cell 2)
clean_df = (clean_df
    .withColumn("is_duplicate_report", F.col("status_description").startswith("Duplicate"))
    .withColumn("status_group",
        F.when(F.col("status_description").contains("Closed"), "Closed")
         .when(F.col("status_description").contains("Open"),   "Open")
         .otherwise("Unknown"))
    .withColumn("is_open", F.col("status_group") == "Open")
    .withColumn("status_date_conflict",
        (F.col("is_open") & F.col("closed_date").isNotNull()) |
        ((F.col("status_group") == "Closed") & F.col("closed_date").isNull()))
    .withColumn("resolution_days",
        F.when((F.col("status_group") == "Closed") & F.col("closed_date").isNotNull(),
               F.datediff("closed_date", "requested_date")))
    .withColumn("service_category", F.trim(F.split("service_name", " - ").getItem(0)))
    .withColumn("_silver_loaded_utc", F.current_timestamp()))

# Quick summary
display(clean_df.groupBy("status_group", "is_duplicate_report").count().orderBy("status_group"))
print("Status/date conflicts:", f"{clean_df.filter('status_date_conflict').count():,}")
display(clean_df.select("service_request_id", "requested_date", "closed_date", "status_group",
                        "resolution_days", "service_category", "comm_name").limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- nb_silver_311 | Cell 4: Deduplicate + MERGE into Silver ----------
from pyspark.sql.window import Window
from delta.tables import DeltaTable

SILVER = "silver_311_requests"

# 1) Keep ONE row per request: the newest version
clean_df = clean_df.withColumn(
    "_from_incremental", F.col("_source_file").contains("/incremental/"))

w = Window.partitionBy("service_request_id").orderBy(
        F.col("updated_date").desc_nulls_last(),
        F.col("_from_incremental").desc(),
        F.col("_source_file").desc())

dedup_df = (clean_df
    .filter(F.col("service_request_id").isNotNull())
    .withColumn("_rn", F.row_number().over(w))
    .filter("_rn = 1")
    .drop("_rn", "_from_incremental"))

print("Rows before dedup:", f"{clean_df.count():,}")
print("Rows after dedup: ", f"{dedup_df.count():,}")

# 2) First run: create the table. Later runs: MERGE.
if not spark.catalog.tableExists(SILVER):
    dedup_df.write.format("delta").saveAsTable(SILVER)
    print(f"Created {SILVER}")
else:
    target = DeltaTable.forName(spark, SILVER)
    (target.alias("t")
        .merge(dedup_df.alias("s"), "t.service_request_id = s.service_request_id")
        .whenMatchedUpdateAll(condition="s.updated_date >= t.updated_date")
        .whenNotMatchedInsertAll()
        .execute())
    print(f"MERGE into {SILVER} complete")

print("Silver rows:", f"{spark.table(SILVER).count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- nb_silver_311 | Cell 5: Verify Silver ----------
s = spark.table(SILVER)

total      = s.count()
unique_ids = s.select("service_request_id").distinct().count()
print("Total rows:        ", f"{total:,}")
print("Unique request IDs:", f"{unique_ids:,}")
print("Duplicate IDs:     ", f"{total - unique_ids:,}")          # must be 0

# Missing values in key columns
display(s.select(
    F.sum(F.col("service_request_id").isNull().cast("int")).alias("null_id"),
    F.sum(F.col("requested_date").isNull().cast("int")).alias("null_requested_date"),
    F.sum(F.col("service_name").isNull().cast("int")).alias("null_service_name"),
    F.sum(F.col("comm_name").isNull().cast("int")).alias("null_community"),
))

# Date range and impossible values
display(s.select(
    F.min("requested_date").alias("first_request"),
    F.max("requested_date").alias("last_request"),
    F.sum((F.col("resolution_days") < 0).cast("int")).alias("negative_resolution_days"),
    F.sum(F.col("status_date_conflict").cast("int")).alias("status_date_conflicts"),
))

# Sneak peek: average days to close, by department (real requests only)
display(s.filter("status_group = 'Closed' AND NOT is_duplicate_report")
         .groupBy("agency_responsible")
         .agg(F.count("*").alias("closed_requests"),
              F.round(F.avg("resolution_days"), 1).alias("avg_days_to_close"))
         .filter("closed_requests >= 1000")
         .orderBy(F.desc("avg_days_to_close"))
         .limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
