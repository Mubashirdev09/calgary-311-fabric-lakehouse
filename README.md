# Calgary 311 Data Platform on Microsoft Fabric

An **automatic data pipeline and Power BI report** built on **Microsoft Fabric**, using real public 311 data from the City of Calgary. Every morning at 7 AM, it collects new and changed requests, cleans them, checks their quality, and updates a 5-page report, with nobody touching it.

> **Status:** Complete. The pipeline has run by itself every morning since Dec 29, 2026, every push is checked automatically (CI), and the platform is promoted from Dev to Prod with a deployment pipeline (CD).

---

## The project in one minute

**The problem:** Calgary residents call **311** to report non-emergency problems (potholes, garbage, snow, noise). The City gets about **half a million requests a year**, and the data changes every day as new requests arrive and old ones close. Managers need **one trusted, up-to-date place** to see what's happening.

**What I built:**

```
City of Calgary website (311 data)
        │  every day at 7 AM: only new or changed requests
        ▼
Fabric pipeline runs 4 notebooks in order
        │
        ▼
Lakehouse (lh_311)
  Bronze   raw data, saved exactly as received
  Silver   cleaned data, no duplicates
     │     9 quality checks: stop if the data looks wrong
  Gold     star schema, ready for reports
        │
        ▼
Power BI report (5 pages), always up to date
```

**What the data showed:**

1. **Demand peaks every summer** at nearly double the winter level. June is the busiest month.
2. **Averages mislead.** Mobility (roads) looks slowest with an average of about 36 days, but **half its requests are closed within 1 day**. A small number of very long jobs pull the average up. Citywide, a typical request takes **3 days**, and about **7 in 10** are closed within a week.
3. **The backlog is old.** Of **56,251** open requests, **31,215 (over half)** have been waiting **more than a year**. The oldest are general "Contact Us" enquiries from January 2023, which likely need a clean-up review rather than more staff. **Mobility holds over half** of all open requests.
4. **The busiest area is shifting.** Across all years, Downtown Commercial Core has the most requests, but **Beltline** has been the busiest in 2025 and 2026.
5. **Some information is missing.** About **7 in 10** requests don't record how they came in (phone, app, web), and about **7%** aren't tied to any place (like lost property or program sign-ups).

**Tools:** Microsoft Fabric (Lakehouse, Notebooks, Data Pipeline, Direct Lake, Deployment Pipelines), PySpark, Delta Lake, DAX, Power BI, Git (Azure DevOps and GitHub), GitHub Actions.

### Screenshots

| | |
|---|---|
| ![Overview](screenshots/01_report_overview.png) | ![Departments](screenshots/02_report_departments.png) |
| **How busy is 311?** | **Who's fast, who's slow?** |
| ![Backlog](screenshots/03_report_backlog.png) | ![Neighbourhoods](screenshots/04_report_neighbourhoods.png) |
| **What's still waiting?** | **Where are the problems?** |
| ![Data quality](screenshots/05_report_data_quality.png) | ![Star schema](screenshots/06_semantic_model_star_schema.png) |
| **Can we trust it?** | **The star schema behind the report** |
| ![Scheduled run](screenshots/07_pipeline_scheduled_run.png) | ![Azure DevOps](screenshots/08_azure_devops_repo.png) |
| **The pipeline's 7 AM run, started by the schedule** | **The code in Azure DevOps (Git)** |
| ![Lakehouse](screenshots/09_lakehouse_medallion_layers.png) | ![Git](screenshots/10_workspace_git_synced.png) |
| **Bronze, Silver and Gold in one lakehouse** | **Every item saved in Git** |
| ![Deployment](screenshots/11_deployment_pipeline.png) | |
| **Dev to Prod with a deployment pipeline** | |

---

## The data

- **Source:** City of Calgary Open Data, *311 Service Requests*
- **How we get it:** through the City's online API (a web link that sends data to our code)
- **Size:** about 7.6 million requests since 2010. This project uses **2023 to today: 2,037,081 requests** (as of Dec 29, 2026)
- **Updated:** daily by the City
- **Important columns:** request ID, date requested, date updated, date closed, status, type of request, department, neighbourhood, location

---

## Where everything lives

All the data is in one lakehouse, `lh_311`. The layers are separated by name:

| Layer | Where | What's in it |
|---|---|---|
| 🥉 **Bronze** | `Files/bronze/calgary_311/` | `initial/` (the first big download) and `incremental/` (the daily downloads), as raw JSON |
| 🥈 **Silver** | Tables | `silver_311_requests`: one clean row per request |
| 🥇 **Gold** | Tables | `fact_requests`, `dim_service`, `dim_community`, `dim_status`, `dim_source`, `dim_date` |
| ⚙️ **Control** | Tables | `etl_watermark` (the bookmark), `etl_load_log` (the diary of every download) |
| 💂 **Quality** | Tables | `dq_results`: every quality check ever run |

---

## Progress

| Step | What it does | Status |
|---|---|---|
| 1 | Set up Fabric, storage and Git | ✅ Done |
| 2 | Bronze: collect all the raw data, then only new changes every day | ✅ Done |
| 3 | Silver: clean the data and remove duplicates | ✅ Done |
| 4 | Quality checks: stop bad data automatically | ✅ Done |
| 5 | Gold: organise data for reports | ✅ Done |
| 6 | Pipeline: run everything automatically every day | ✅ Done |
| 7 | Power BI report | ✅ Done |
| 8 | Dev to Prod deployment pipeline, copy on GitHub | ✅ Done |
| 9 | Automatic checks on every push (CI) | ✅ Done |

---

## Step 1: Setup ✅

- Created a **workspace** (a project folder in Fabric) called `ws_311_dev`
- Created a **lakehouse** (data storage) called `lh_311`
- Made folders for the raw data:
  ```
  Files/bronze/calgary_311/
   ├── initial/       the first big download
   └── incremental/   the small daily downloads
  ```
- Connected Fabric to **Git** (Azure DevOps), so every change to the code is saved with history
- **Only code goes to Git. The data stays in the lakehouse.**

---

## Step 2: Collecting the raw data (Bronze) ✅

### The first big download (runs once)
Notebook: `nb_bronze_ingest_311`
- Downloads every request from **January 2023 to today**
- Downloads **one month at a time**, because asking for everything at once was too slow
- Saves the data **exactly as received**, without changing anything
- **Result: 2,036,517 requests, exactly matching the City's own count**
- Saves a **bookmark** (called a *watermark*): the date of the latest change it saw

### The small daily download (runs every day)
Notebook: `nb_bronze_incremental_311`
- Reads the bookmark
- Asks the City: *"What is new or changed since my bookmark?"*
- This catches **new requests** and **old requests that were updated or closed**
- Saves them in a new folder for that day
- Moves the bookmark forward **only if new data arrived**, so nothing is ever skipped
- It **re-checks the bookmark day itself** each time, because the City's dates have no time of day. The copies this creates are removed in Silver

### Two small tracking tables
| Table | What it keeps |
|---|---|
| `etl_watermark` | the current bookmark (always one row) |
| `etl_load_log` | a diary of every run: when, how many rows, where they were saved |

---

## Step 3: Cleaning the data (Silver) ✅

Notebook: `nb_silver_311`

### What it does, in 5 steps
1. **Read** all the raw files, using a fixed list of expected columns. If a record is missing a column (like address), it is filled with "blank" instead of breaking
2. **Look at the real values first**, before making any cleaning rules
3. **Clean:** remove extra spaces, turn empty text into "blank", turn text dates into real dates, turn text locations into numbers
4. **Add helpful columns:**
   - `status_group`: Open or Closed
   - `is_open`: still waiting to be fixed?
   - `is_duplicate_report`: did the City mark it as a copy of another request?
   - `status_date_conflict`: does the status disagree with the closed date?
   - `resolution_days`: how many days it took to fix
   - `service_category`: the short group of the service
5. **Remove copies and save** to the table `silver_311_requests`, using **MERGE**:
   - a new request is **added**
   - a request that changed is **updated** (only if the new copy is newer)
   - the same request is **never added twice**

### Results
| Check | Result |
|---|---|
| Rows before removing copies | 2,037,241 |
| Rows in Silver | **2,036,517** (724 copies removed) |
| Duplicate request IDs | **0** |
| Requests missing an ID or a date | **0** |
| Requests fixed before they were reported | **0** |
| Ran it a second time | still **2,036,517** rows, so MERGE adds no copies |

### What we found while cleaning
- **19,061 requests are marked "Duplicate"** by the City (two people reporting the same problem). They are kept but flagged
- **About 4,000 requests** say "Open" but also have a closed date. They are flagged. The current status is treated as the truth
- **There are no exact locations.** Every location is the **centre of a neighbourhood**, so maps show requests **by neighbourhood**, not as exact dots
- **69% of requests** have the contact method "Other", so we only know the exact channel for about a third of requests

---

## Step 4: Automatic quality checks ✅

Notebook: `nb_quality_311`

This notebook works like a **security guard**. It runs after Silver, every time, and checks the data against a list of rules. Every result is saved in a table called `dq_results`, so there is a full history of data quality.

There are two kinds of checks:
- **FAIL:** something is definitely wrong, so the pipeline **stops** and bad data never reaches the report
- **WARN:** something looks odd, so it is **noted**, but the pipeline carries on

| # | Check | Type | Rule |
|---|---|---|---|
| 1 | Unique request IDs | FAIL | no ID appears twice |
| 2 | Required information | FAIL | every request has an ID, a date and a service |
| 3 | Impossible dates | FAIL | nothing closed before it was reported |
| 4 | Future dates | FAIL | no request dated in the future |
| 5 | Known statuses | FAIL | only the 4 statuses we know |
| 6 | Row count | FAIL | Silver never gets smaller than last time |
| 7 | Status vs closed date | WARN | under 1% of rows disagree |
| 8 | Location inside Calgary | WARN | no points far outside the city |
| 9 | Fresh data | WARN | newest update is at most 3 days old |

**Tested on purpose:** on Dec 28, I temporarily removed "Open" from the list of known statuses. The check flagged **53,990** "unknown" requests, and the notebook **stopped with an error, as designed**. Then I put it back. That failure is still visible on the report's data quality page, as proof the guard works.

---

## Step 5: Organising the data for reports (Gold) ✅

Notebook: `nb_gold_311`

Silver is one big wide table. Power BI works best with a **star schema**: one table of **events** in the middle, and small **description tables** around it.

```
             dim_date
                │
dim_service ── fact_requests ── dim_community
                │       │
         dim_status   dim_source
```

Think of a store receipt: it doesn't describe the milk, it just says **item #4471, qty 1**. The description lives in the product list. In the same way, `fact_requests` only holds **IDs, dates and numbers**, and the names live in the small tables.

| Table | One row = | Rows |
|---|---|---|
| `fact_requests` | one 311 request | about **2 million** |
| `dim_service` | one service + department | 1,157 |
| `dim_community` | one neighbourhood | 323 |
| `dim_status` | one status label | 4 |
| `dim_source` | one way of reporting | 4 |
| `dim_date` | one calendar day (2023 to end of next year) | 1,826 |

### Choices I made
- **Grain first:** one row in the fact table = one request. Every number depends on this
- **Hash keys:** each service, community, status and source gets a number ID made from its text. The same text always gives the same ID, so keys never change between runs
- **The calendar is generated**, not taken from the data, so days with zero requests still exist and trend lines don't break. It extends itself each year
- **Rebuilt from Silver every run:** Silver already removes copies, and 2 million rows rebuild in about a minute, so Gold can never drift out of step
- **"No location" instead of blank:** 137,000+ requests have no neighbourhood. I checked what they were (transit lost property, business feedback, program sign-ups, venue bookings, job questions). They aren't tied to a place, so they are labelled **"No location"** instead of "Unknown", which would wrongly suggest bad data

### Checks (the notebook stops if any fail)
| Check | Result |
|---|---|
| Fact rows = Silver rows | ✅ |
| Every table's ID is unique | ✅ all 6 tables |
| Broken links (fact ID with no match in a description table) | ✅ 0, across all 7 links |
| Requests without a start date | ✅ 0 |

---

## Step 6: Running everything automatically (Pipeline) ✅

Pipeline: `pl_master_311`

A **pipeline** is like a robot conductor: it runs the notebooks **in the right order, every morning, while nobody is watching**.

```
⏰ 7:00 AM every day
   ▼
Bronze incremental  → get what's new from the City
   ▼ only if it worked
Silver              → clean it and MERGE
   ▼ only if it worked
Quality gate        → the security guard's 9 checks
   ▼ only if every FAIL check passed
Gold                → rebuild the star schema for Power BI
```

Every arrow means **"only if the step before worked"**. So if the guard finds bad data, **Gold is never rebuilt**, and the report keeps showing yesterday's trusted numbers.

### Choices I made
- **Retries on Bronze, Silver and Gold** (2 tries, 2 minutes apart), because running them twice is safe: the bookmark only moves after success, Silver removes copies, and Gold is fully rebuilt. This is called being **idempotent**
- **No retries on the Quality gate.** If the guard stops the pipeline because of bad data, trying again won't fix the data
- **All 4 notebooks share one Spark session** (see below)
- **Runs once a day**, because the City updates its data once a day
- **Failure alerts** go to my university email
- **The schedule ends on Feb 28, 2027**, just before the free Fabric trial ends, so it stops cleanly instead of failing every day

### The first runs failed, and how I fixed it
| Run | What happened |
|---|---|
| 1 | Bronze ✅, then **Silver failed after 19 seconds** with error 430 ("no Spark capacity left") |
| 2 | Added retries. Silver failed, **retried after 2 minutes and worked**, then the **Quality gate failed** with the same 430 |
| 3 | Turned on **shared Spark sessions**: every step started within 1 second of the one before, **0 failures**, about 5.5 minutes in total |

**The cause:** each notebook started its **own** Spark session, and on the small trial capacity, the previous one hadn't finished shutting down when the next one asked for space. **The fix:** let all 4 notebooks **share one session** (Fabric's "high concurrency mode for pipelines").

### Proof it runs by itself
| | |
|---|---|
| First scheduled run | **Dec 29, 2026, started 7:00:16 AM**, nobody at the computer |
| Result | ✅ all 4 steps succeeded in **6 minutes 8 seconds** |

**"Succeeded" is not the same as "new data".** That morning, the City hadn't published anything newer than Dec 27, so the pipeline downloaded the same records again and changed nothing. That's why the quality checks include a **freshness check**: it warns if the newest data is more than 3 days old.

---

## Step 7: The Power BI report ✅

Semantic model: `sm_311` · Report: `rpt_311`

### How the report gets its data: Direct Lake
Normally Power BI makes a **copy** of the data that has to be refreshed. **Direct Lake** reads the Gold tables **directly**, with no copy. So when the 7 AM pipeline rebuilds Gold, **the report is up to date straight away**. (The day after I built it, the total had grown by 564 requests on its own.)

### The semantic model (the "brain" behind the report)
- **6 relationships** forming the star: each description table links to `fact_requests`, one to many, filtering in one direction
- **Two dates, one calendar:** the "requested" date is the main link. The "closed" date has a second, sleeping link that is switched on only in the "closed by date" calculation
- **Assume referential integrity** is turned on only where the Gold checks guarantee every ID has a match (not for closed date, which is blank for open requests)
- **Tidy settings:** the calendar is marked as the date table, months and weekdays sort in calendar order, ID columns are hidden, and columns like "year" are never added up by accident

### The calculations (DAX measures), grouped by job
| Group | Measures |
|---|---|
| Counts | Total, open and closed requests, closed by the date they closed |
| Speed | Typical (median) and average days to close, % closed within 7 days, requests over 30 days |
| Backlog | Average days open (counted live from today's date), open for over a year |
| Report text | When the data was last updated (in Toronto time), busiest neighbourhood, dynamic chart titles |
| Colours | Highlight the busiest month and the biggest backlog automatically |
| Data quality | How many of today's checks passed, which rows belong to today's run |

All measures are built on one foundation: **Total Requests = count the rows**, which works because one row = one request.

### The 5 pages
Each page answers **one question**, and each chart title states **what the chart shows**, not just what it is.

| Page | Question | Main finding |
|---|---|---|
| How busy is 311? | volume and patterns | demand peaks every summer, nearly double the winter level |
| Who's fast, who's slow? | department speed | averages mislead: Mobility about 36 days on average, 1 day typical. Calgary Transit is slowest for a typical request (9 days) |
| What's still waiting? | the backlog | over half of open requests are more than a year old. Mobility holds over half of the backlog |
| Where are the problems? | geography | Downtown leads overall, Beltline in 2025 and 2026 |
| Can we trust it? | data quality | today's 9 checks, plus every failure the guard has ever caught |

### Design choices
- **Median first, average second.** The headline uses the typical (median) time, because a few very slow jobs make the average misleading
- **Colour means something.** Light blue for normal data, dark blue to highlight, soft coral only for warnings (like the biggest backlog or slow departments), grey for unknown information
- **Titles that can't go stale.** Titles that name a "winner" (like the busiest neighbourhood) are written by a calculation, so they stay true when the data changes or someone picks a different year
- **Full numbers on cards** (2,037,081, not "2M")

### Mistakes the report could have made, and how I avoided them
| Trap | What I did |
|---|---|
| The current month isn't finished, so it looks like a sudden drop | Charts only show **complete months** |
| Totals by month mixed 4 years for some months and 3 for December | Compare **the same complete years** for every month |
| Recent periods look faster, because their slow requests haven't closed yet | Flagged it instead of reporting a false improvement |
| The "last updated" time was in UTC, 5 hours ahead of Toronto | Converted it to Toronto time |
| "No location" showed up as the "busiest neighbourhood" | Removed it from the ranking; a separate card shows it instead |
| Bigger departments naturally have more slow cases | Coloured only **rates** (like % closed in 7 days) as good or bad, never raw counts |

---

## Step 8: From Development to Production ✅

Deployment pipeline: `dp_calgary_311`

At a company, you never build in the place people use. It's like a restaurant: new recipes are tried in the **test kitchen** (Dev), and only proven ones go on the **menu** (Prod).

```
ws_311_dev (Development)  ──Deploy──▶  ws_311_prod (Production)
 where I build and test                  what people would use
 connected to Git                        no Git: changes only arrive through the pipeline
```

### What I did
1. Created a second workspace, `ws_311_prod`, on the same Fabric trial
2. Created a **deployment pipeline** with two stages: Development and Production
3. Compared the stages (all 9 items were "only in Dev"), selected everything, and **deployed** with a release note: *"First release: full Calgary 311 platform from Dev"* (Dec 30, 2026)
4. **Checked every connection in Prod** afterwards

### What a deployment copies, and what it doesn't
| Copied | Not copied |
|---|---|
| notebook code | the **data** (Prod's lakehouse starts empty) |
| pipeline steps, arrows and retries | the **API token** (secrets are never deployed) |
| semantic model relationships and measures | the Git connection (Prod has none, on purpose) |
| report pages and visuals | |

### Checking the connections in Prod
A classic mistake is a "production" item that quietly still points to Dev. So after deploying I checked:

| Item | Result |
|---|---|
| Notebooks | ✅ automatically re-attached to **Prod's** lakehouse |
| Pipeline steps | ✅ call **Prod's** notebooks |
| Semantic model | ✅ points to **Prod's** lakehouse (it shows warnings because that lakehouse is still empty, which proves it isn't reading Dev's data) |
| Pipeline schedule | ⚠️ **the 7 AM schedule had been copied too**, so I **turned it off** in Prod. Running it on an empty lakehouse, without the token, would fail every morning and compete with Dev for Spark capacity |

**Rule I followed:** a schedule should only exist where the data and secrets it needs exist. Right now, that's Dev.

### Why Prod has no data yet
Loading Prod would mean uploading the token and re-running the 2-million-row first download, which uses a lot of the free trial. The **structure** is fully promoted and verified. In a real setup, the next step would be to load Prod, turn its schedule on, and run Dev only by hand.

### Copy on GitHub
The whole Azure DevOps history (every commit since day one), plus this README, the screenshots and a PDF of the report, was pushed to my personal GitHub, so the project stays available even if the university account is closed.

---

## Step 9: Automatic checks on every push (CI) ✅

Workflow: `.github/workflows/ci.yml` (GitHub Actions)

Every time code is pushed, a robot checks it automatically, before anything is promoted to Prod. Nobody has to press a button.

| # | Check | Why it matters |
|---|---|---|
| 1 | **No secrets anywhere in the history** (gitleaks) | catches an accidentally pasted API token, in every commit since day one |
| 2 | **Notebook code has no syntax errors** (ruff) | a typo is caught before it breaks the 7 AM run |
| 3 | **All Fabric JSON files are valid** | a broken pipeline or report definition can't be promoted |
| 4 | **Every README image exists** | no broken pictures on the published page |

### It caught a real problem on its first run
| Run | Result |
|---|---|
| CI #1 | ❌ **failed**: the README pointed to a screenshot that hadn't been added yet. Checks 1 to 3 passed, including **no secrets found in the whole history** |
| CI #2 | ✅ **passed** after adding the screenshot |

### How CI and CD fit together
```
I change something in Dev and commit
      ▼
CI: the robot checks it automatically (secrets, code, files)
      ▼ only if everything passes
CD: I promote it to Prod with the deployment pipeline (a manual approval)
```

**Why CI runs on GitHub:** new Azure DevOps organisations don't get free pipeline runners straight away, while GitHub Actions is free for public projects. In a company, the same checks would run in Azure Pipelines, directly on the DevOps repository.

**What CI does not check:** the data itself. That's the job of the quality gate (Step 4), which tests the data every morning.

---

## Problems I solved along the way

| Problem | What I did |
|---|---|
| The Toronto 311 data was missing important columns (no request ID, no closed date) | Switched to Calgary's data, which has everything needed |
| GitHub was blocked by the university account | Used **Azure DevOps** for Git instead. The final code will be copied to GitHub |
| Asking the City for 2 million rows at once kept timing out | Downloaded **one month at a time**, sorted by the City's fast internal ID |
| Sometimes the City's website fails for a moment | The code **waits and tries again** (2, 4, 8, 16, 32 seconds) |
| The API password (token) must stay secret | It's stored in a file that **never goes to Git**. In a real company, this would use Azure Key Vault |
| Some records leave out columns (like address) | Used a **fixed list of columns** when reading, so missing ones become "blank" |
| When removing copies, sorting by file name would keep the **older** copy | Added a rule: **daily files win** over the first big download |
| "Days open" changes every day | Not stored anywhere. It's calculated live in Power BI |
| A quality check that has never failed might not be working | Forced a failure on purpose to prove the pipeline stops |
| The pipeline was first created in "My workspace", which isn't connected to Git | Re-created it inside `ws_311_dev` |
| Pipeline steps failed with error 430 (no Spark capacity) | Added retries, then made the notebooks **share one Spark session** |
| Power BI cards shortened big numbers to "2M" | Made separate text versions of the numbers just for cards |
| Editing a measure by accident broke every measure built on it | Restored it, and learned that the formula bar always edits whatever is selected |
| The deployment copied the 7 AM schedule into Prod | Checked every item after deploying, found it, and turned it off |
| The first CI run failed on a missing screenshot | Added the image; the second run passed |

---

## Files in this project

```
fabric/
 ├── lh_311.Lakehouse/                   the lakehouse setup
 ├── nb_bronze_ingest_311.Notebook/      the first big download
 ├── nb_bronze_incremental_311.Notebook/ the daily download
 ├── nb_silver_311.Notebook/             cleaning + MERGE
 ├── nb_quality_311.Notebook/            quality checks
 ├── nb_gold_311.Notebook/               star schema for Power BI
 ├── pl_master_311.DataPipeline/         the daily pipeline
 ├── sm_311.SemanticModel/               relationships and measures
 └── rpt_311.Report/                     the 5-page report
.github/workflows/ci.yml                 automatic checks on every push
screenshots/                             images used in this README
README.md
```

---

## Limits

- The City's dates have **no time of day**, so "time to fix" is measured in **days**
- **No exact locations**, only neighbourhood centre points
- **69% of requests** don't record a specific contact method
- Only **2023 onward** is loaded
- **Silver re-reads all the raw data every day.** That's fine at 2 million rows, but the next improvement would be to read only the new daily folders
- The pipeline runs under **my own account**. In a company, it would use a **service account** so it keeps working if a person leaves
- The layers are separated **by table name**. In a bigger project, I'd use separate schemas or lakehouses for Bronze, Silver and Gold
- The "last updated" time is shifted 5 hours for Toronto winter time. It would need adjusting for daylight saving (March to November)
- **Prod is promoted but not loaded with data**, to save trial capacity
- CI runs when changes are pushed to GitHub. Fabric commits land in Azure DevOps first, so they're checked when synced to GitHub
- The project runs on a **free Fabric trial**

---

## Possible next steps

- Load data into Prod, turn on its schedule, and run Dev only by hand
- Read only the new Bronze folders in Silver, instead of everything
- Run the CI checks in Azure Pipelines, directly on the DevOps repository

---

## Data credit

Contains information licensed under the Open Government Licence (City of Calgary).

## Author

Abdul Rahman Syed
