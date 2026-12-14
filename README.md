# E-Commerce Data Pipeline

Extracts e-commerce tables from MySQL and lands them as Parquet in an S3 data lake. Airflow (on Docker) schedules the runs; Terraform provisions the AWS side; GitHub Actions runs the tests and deploys.

```
MySQL ──► src/ingestion/mysql_to_s3.py ──► s3://<bucket>/raw/mysql/<table>/ingestion_date=YYYY-MM-DD/*.parquet
                     │
                     └─ watermarks ──► s3://<bucket>/control/watermarks/mysql/<table>.json
```

## Repository layout

| Path | What it is |
|---|---|
| `src/ingestion/mysql_to_s3.py` | The loader. Ingests one table per run. |
| `src/ingestion/table_config.py` | `TABLE_CONFIG`: every table the pipeline ingests and how. |
| `airflow/dags/` | `mysql_to_s3_dev` and `mysql_to_s3_prod`: one task per table in `TABLE_CONFIG`. |
| `tests/ingestion/` | Unit tests. MySQL and S3 are faked; no credentials needed. |
| `terraform/` | S3 lake bucket and IAM, per environment (`dev`, `prod`). |
| `scripts/` | Manual smoke checks and one-off utilities. Not part of the pipeline. |

## Setup

```bash
pip install -r requirements.txt
```

Create a `.env` in the repo root (never commit it):

```
MYSQL_HOST=...
MYSQL_PORT=3306
MYSQL_USER=...
MYSQL_PASSWORD=...
MYSQL_DATABASE=...
ENVIRONMENT=dev
S3_BUCKET=<lake bucket>
```

## Running an ingestion

From the repo root:

```bash
python -m src.ingestion.mysql_to_s3 --table orders
```

`--table` must be a key of `TABLE_CONFIG`. In Airflow, each table is its own task, so one table failing doesn't block the others.

## Load types

Each table in `TABLE_CONFIG` has a `load_type`:

- **`full_snapshot`**: reads the whole table every run. Writes `raw/mysql/<table>/ingestion_date=<today>/<table>.parquet`. No watermark.
- **`incremental`**: reads only rows changed since the last successful run, tracked by a watermark on `watermark_column` (e.g. `updated_at`).

## The first incremental ingest

There is no separate backfill script. **The first run of an incremental table is its full load:**

1. The loader looks for `control/watermarks/mysql/<table>.json`. If the file doesn't exist, this is the first run. Any other S3 error (e.g. access denied) stops the run instead of falling back to a full reload.
2. It extracts every row with `watermark_column <= NOW() - 60s`. The most recent minute is left for the next run, so rows from transactions that haven't committed yet aren't skipped.
3. It writes `raw/mysql/<table>/ingestion_date=<today>/<table>_from_start.parquet`.
4. It re-reads the file from S3 and checks the row count.
5. Only after that check passes does it save the first watermark: the newest `watermark_column` value it loaded.

Every later run continues from that watermark. If the first run fails at any step, no watermark is saved, so the next run is the first run again and overwrites the same `_from_start` file.

To start a table again from scratch, delete its watermark file. The next run reloads everything.

### Adding a new table

Add an entry to `src/ingestion/table_config.py`:

```python
"returns": {
    "name": "returns",
    "primary_key": "return_id",
    "load_type": "incremental",
    "watermark_column": "updated_at",
    "s3_prefix": "raw/mysql/returns",
    "watermark_key": "control/watermarks/mysql/returns.json",
},
```

That's all. The DAGs pick it up as a new task, and its first run does the full load described above. Requirements for incremental tables:

- `watermark_column` must be a `DATETIME` or `TIMESTAMP` column that is updated on every insert and update. The loader checks the type and fails if the column is missing or has another type.
- `s3_prefix` must be `raw/mysql/<name>` and `watermark_key` must be `control/watermarks/mysql/<name>.json`. A test checks both.

For a `full_snapshot` table, set `watermark_column` and `watermark_key` to `None`.

## How incremental runs work

Each run reads the window

```
watermark - 5 min  <  watermark_column  <=  NOW() - 60 s
```

- **Lookback (5 min, `LOOKBACK_SECONDS`):** re-reads rows just before the watermark, to catch rows that committed late with an older timestamp. Files can overlap by those 5 minutes, so consumers should deduplicate by primary key, keeping the newest `updated_at`.
- **Safety lag (60 s, `SAFETY_LAG_SECONDS`):** leaves the newest minute for the next run.
- **`TIMESTAMP` columns** are read in UTC. **`DATETIME` columns** are read as stored.

Output: `raw/mysql/<table>/ingestion_date=<today>/<table>_from_<watermark>.parquet`. The file name depends only on the starting watermark, so retrying a failed run overwrites its file instead of adding a duplicate.

The watermark only moves forward, and only after the upload passes validation. A run that finds no rows uploads nothing and leaves the watermark unchanged.

## Tests

```bash
ENVIRONMENT=test S3_BUCKET=test-bucket python -m pytest tests/ -v
```

PowerShell:

```powershell
$env:ENVIRONMENT='test'; $env:S3_BUCKET='test-bucket'; python -m pytest tests/ -v
```

CI runs these on pushes to `dev` and on pull requests to `dev` and `main`.
