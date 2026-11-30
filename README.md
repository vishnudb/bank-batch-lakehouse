# Bank Daily Batch Lakehouse (Databricks, Delta Lake, PySpark)

An incremental batch pipeline that ingests daily bank transaction files from AWS S3 with Auto Loader, cleans and validates them with a quarantine table, keeps customer and account history with SCD Type 2, and produces reporting tables for branch managers and a fraud team. Built on Databricks with the medallion architecture and orchestrated by a Workflows job.

## Architecture

![Architecture](docs/architecture_final.png)

### Data flow (text version)
```
S3 landing folder (external volume)
   |-- customers.csv      (full file each run)
   |-- accounts.csv       (full file each run)
   `-- transactions/ingest_date=YYYY-MM-DD/*.csv   (new file each day)
        |
        v
BRONZE   raw data as strings + source_file, ingest_ts, batch_date
        |
        v
SILVER   typed, standardized, deduplicated, validated, enriched
        |             `--> silver_transactions_rejected (bad rows + reject_reason)
        v
GOLD     business reporting tables
        |
        v
VALIDATE reconciliation checks (job fails if counts do not match)
```

## Design decisions

| Data | Load type | Why |
| --- | --- | --- |
| customers, accounts | Full refresh (overwrite) | Small reference data, reloaded in full each run |
| transactions | Incremental batch (Auto Loader, `availableNow`, append-only bronze) | Large, growing data; only new files are processed each run |

- **Bronze keeps raw strings** (`inferSchema` off) so no data is lost and the schema stays stable across days.
- **Silver** casts types, parses two date formats, standardizes case, removes repeated transactions (`row_number` over `txn_id`, latest `ingest_ts` wins), quarantines invalid rows, and `MERGE`s into the target on `txn_id`.
- **Idempotent reruns:** Auto Loader checkpoints track processed files, silver uses `MERGE`, gold is rebuilt from silver. Running the job twice gives the same result.
- **Data quality:** rows with a missing or non-positive amount, an invalid date, or an unknown account go to `silver_transactions_rejected` with a `reject_reason`.

## Tables

| Layer | Table | Description |
| --- | --- | --- |
| Bronze | `bronze_customers`, `bronze_accounts` | Raw reference data, overwritten each run |
| Bronze | `bronze_transactions` | Raw transactions, append-only, one row per row received |
| Silver | `silver_customers`, `silver_accounts` | Cleaned reference data |
| Silver | `silver_transactions` | Valid, deduplicated, enriched with branch, city, segment |
| Silver | `silver_transactions_rejected` | Invalid rows with the reason |
| Silver | `dim_customers`, `dim_accounts` | SCD Type 2 history with `effective_from`, `effective_to`, `is_current` |
| Gold | `gold_branch_daily_summary` | Credits, debits and net flow by branch and day |
| Gold | `gold_customer_monthly_spend` | Monthly debit spend per customer, ranked within segment |
| Gold | `gold_high_value_flags` | Successful debits above 50,000 for the fraud team |
| Gold | `gold_failed_txn_rate` | Failed transaction percentage by branch |

## Workflow job

![jobs run graph](docs/jobs_run_graph.png)

`bank_daily_batch` has five tasks:

1. `01_bronze_reference`
2. `02_bronze_transactions` (runs in parallel with task 1)
3. `03_silver` (depends on 1 and 2)
4. `04_gold`
5. `05_validate`

Job parameter `run_date` = `{{job.start_time.iso_date}}`. Retries are set on each task, with an email alert on failure and a daily schedule.

The SCD Type 2 load (`06_dim_scd2`) is run separately, once per snapshot date (see below).

## Validation

`05_validate` fails the job if any of these is false:
- valid + rejected = distinct transactions in bronze
- no duplicate `txn_id` in silver
- gold totals match silver

## SCD Type 2 dimensions

`dim_customers` and `dim_accounts` keep a full history of changes using SCD Type 2.
Each day a full snapshot is loaded; a row whose tracked attributes changed (detected with a SHA-256 row hash)
closes its current version and adds a new one.

| Column | Meaning |
| --- | --- |
| `effective_from` | Date this version became valid |
| `effective_to` | Date it stopped being valid (`9999-12-31` while current) |
| `is_current` | `true` for the latest version |

Implementation: one Delta `MERGE` over a staged source. Every source row matches the current target row to close it
when the hash differs, and a second copy of each changed row with a NULL merge key is always inserted as the new version.

![SCD2 history for one customer](docs/scd2_customer_history.png)

| Snapshot | dim_customers total / current | dim_accounts total / current |
| --- | --- | --- |
| 2026-11-24 | 200 / 200 | 400 / 400 |
| 2026-11-25 | 220 / 205 | 418 / 406 |
| 2026-11-26 | 234 / 208 | 430 / 410 |

Re-running a snapshot leaves the counts unchanged (idempotent).

## Results (sample data)

The data is synthetic and small (about 170 transactions). It is built to test pipeline logic, not performance.

| Check | Result |
| --- | --- |
| Bronze transactions after 3 daily files | 176 rows (170 distinct) |
| Silver valid / rejected | 86 / 84 |
| Duplicates in silver | 0 |
| Rerun with no new file | Counts unchanged |

## Repository layout

```
bank-batch-lakehouse/
  README.md
  data_generator/
    gen_bank_data.py
    gen_scd_snapshots.py
  notebooks/
    01_bronze_reference.py
    02_bronze_transactions.py
    03_silver.py
    04_gold.py
    05_validate.py
    06_dim_scd2.py
  docs/
    architecture_final.png
    jobs_run_graph.png
    scd2_customer_history.png
```

## How to run

### 1. Prepare the data
1. Generate the sample data with `data_generator/gen_bank_data.py` (customers, accounts and three daily transaction files).
2. Generate the SCD2 snapshots with `data_generator/gen_scd_snapshots.py` (three daily full snapshots of customers and accounts with changes).
3. Upload everything to an S3 location registered as a Unity Catalog external volume, laid out as:
   ```
   landing/customers/customers.csv
   landing/accounts/accounts.csv
   landing/transactions/ingest_date=YYYY-MM-DD/txn_YYYY-MM-DD.csv
   landing/scd/customers/snapshot_date=YYYY-MM-DD/customers.csv
   landing/scd/accounts/snapshot_date=YYYY-MM-DD/accounts.csv
   ```

### 2. Set up Databricks
1. Import the notebooks from `notebooks/` into a workspace folder.
2. Create the schemas: `bank_bronze`, `bank_silver`, `bank_gold`.
3. Set the notebook parameters (widgets):

| Parameter | Used by | Example |
| --- | --- | --- |
| `catalog` | all notebooks | `<your_catalog>` |
| `run_date` | notebooks 01 to 05 | `2026-11-24` |
| `landing_path` | 06_dim_scd2 | `/Volumes/<catalog>/<schema>/bank/landing` |
| `snapshot_date` | 06_dim_scd2 | `2026-11-24` |

### 3. Run the pipeline
1. Create the job `bank_daily_batch` with tasks 01 to 05 in order (01 and 02 can run in parallel; 03 depends on both), a `run_date` job parameter, retries and a failure alert.
2. Load the transaction files one day at a time (day 1, then day 2, then day 3) and run the job after each. Bronze row counts should grow 100, 123, 176, and silver should end with 170 distinct transactions.
3. Run it again with no new file to confirm the counts do not change.

### 4. Run the SCD Type 2 load
1. Run `06_dim_scd2` once per snapshot date, **in date order**: `2026-11-24`, `2026-11-25`, `2026-11-26`.
2. Check the counts after each run against the SCD Type 2 count table above.
3. Run the last date again to confirm the load is idempotent.

## Skills demonstrated

- **Ingestion:** Auto Loader, incremental batch, full refresh, S3 external volumes
- **Transformation:** PySpark, Spark SQL, Delta Lake `MERGE`, deduplication
- **Data modeling:** medallion architecture, SCD Type 2 (effective-dated history)
- **Quality and reliability:** quarantine table, reconciliation checks, idempotent reruns
- **Orchestration:** Databricks Workflows with parameters, retries, alerts, schedule

