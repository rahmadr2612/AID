# AID Data Engineer Study Case

Runnable local Medallion pipeline based on the supplied workbook and study case.

## Solution

Excel snapshot → immutable Bronze Parquet batch (source hash + ingest metadata) → Silver typed/deduplicated data and quarantine → Gold star schema → DuckDB analytics. The full XLSX is scanned to compare row hashes; only changed/new rows, dimension-impacted rows, and rows inside the configured `updated_at` lookback are upserted into Gold. The checkpoint advances in the same DuckDB transaction as Gold and audit. Amounts use `DECIMAL(18,2)`. See `docs/attachment_alignment.md` and `docs/technical_review.md` for scope and remaining production gaps.

## Setup and run

Python 3.10+ recommended.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# Place one .xlsx/.xlsm workbook in data/raw, then run:
python -m src.pipeline
```

The workbook is intentionally excluded from Git. By default the pipeline discovers the only `.xlsx` or `.xlsm` file in `data/raw/`; its filename can be anything. If that directory contains multiple workbooks, set `source_file` in `config/config.yaml` to the relative or absolute path of the one to process. The pipeline creates its Bronze, Silver, and Gold output directories on its first run.

## Operations dashboard

Install dependencies from the same environment, then launch the local UI:

```powershell
python -m streamlit run streamlit_app.py
```

Open the local URL printed in the terminal (normally `http://localhost:8501`). The dashboard displays pipeline freshness, run history, transaction activity, and quarantine reasons. The **Jalankan pipeline** button reruns the idempotent pipeline and refreshes the dashboard. The UI avoids customer names, email addresses, and phone numbers. `SOURCE_STALE` means the snapshot's latest `updated_at` is old; this workbook does not provide file-arrival timestamps to determine whether that reflects a source delay.

Source and database paths, `lookback_days`, `amount_min`, and accepted currencies are read from `config/config.yaml`. `sla_minutes` is passed to the freshness checker; no scheduler consumes it. Outputs are stored under `data/bronze`, `data/silver`, and `data/gold`; checkpoint, surrogate map, incremental row hashes, and run audit are in DuckDB; JSON run markers are in `data/gold/`.

## SQL and tests

Run SQL from this directory using the DuckDB Python package, e.g. `python -c "import duckdb; c=duckdb.connect('data/warehouse.duckdb',read_only=True); print(c.sql(open('sql/analytics/daily_totals.sql').read()).df())"`. Schema, validation, reporting examples are in `sql/`. Run unit/integration tests with `python -m unittest discover -s tests -v`.

## Profile, quality, and monitoring

Observed source profile and caveats: `docs/data_dictionary.md` and `docs/data_quality_report.md`. Every run records counts, deltas, watermark before/after, quarantine, latest event, latency, and status in `data/gold/latest_run.json` and DuckDB audit. The workbook is still fully read and hashed each run; the 7-day lookback and row hashes drive incremental DuckDB upserts, not a CDC feed. Arrival-time SLA cannot be proven from this workbook. See `docs/incident_analysis.md`.

## Architecture and production deployment

See `docs/architecture.md`. AWS: S3 + Glue Catalog + MWAA/Step Functions + Glue/Spark when scale requires + Redshift/Athena + CloudWatch. GCP: GCS + Dataflow/Dataproc + Composer + BigQuery + Cloud Monitoring. Azure: ADLS + Data Factory + Databricks/Synapse + Monitor. Add CDC, schema registry/contracts, transactional lakehouse merge, IAM/secrets, encryption, lineage, alert routing, retention, and regulatory access controls. Single-node Pandas/DuckDB is appropriate for this sample; benchmark representative 20M/day workloads before selecting Spark. Partition by event date and compact Parquet files; use column projection/predicate pushdown.

## Limitations and assumptions

The source has no batch manifest, source update history, FX table, or customer master update timestamp. The latest source row is a deterministic dedup fallback, not a claim of authoritative survivorship. Current-active-only reporting excludes inactive customer/branch records; regulatory historical reporting needs SCD2 history and approved status semantics. The sample has IDR and USD; do not aggregate across them without governed FX rates. A short self-introduction video is requested by the case, but cannot be generated or uploaded from this code workspace; a candidate-personalized script is included in `docs/video_script.md`.

The reviewed deck is `presentation/study_case_presentation_reviewed.pptx`.
