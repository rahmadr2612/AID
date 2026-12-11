# Architecture

```mermaid
flowchart LR
  X[Daily Excel snapshot] --> B[Bronze Parquet + provenance]
  B --> S[Silver: typed, deduplicated, quality tagged]
  S --> Q[Quarantine: failed rules]
  S --> G[Gold star schema]
  G --> D[DuckDB analytics]
  G --> M[Run metrics and freshness report]
```

Local implementation uses Pandas for this ~19K-row teaching sample, Parquet per layer, and DuckDB for analytics. Bronze files are immutable per source file hash. The Excel adapter reads the workbook and compares per-transaction row hashes; DuckDB upserts changed rows plus the configured `updated_at` lookback, and the checkpoint commits in the same database transaction as Gold and audit writes. Existing customer/branch surrogate assignments are persisted; new IDs receive deterministic keys. It reconciles the full source snapshot against canonical facts and quarantine on each run. This makes local snapshot replay hybrid/idempotent, but still scans and hashes the full workbook. Production should use source CDC/change manifests instead of full-file reads; partial extracts also need explicit tombstone semantics before this snapshot reconciliation can be reused.

Gold Parquet exports are full snapshots written outside the DuckDB transaction, so a crash can leave Parquet ahead of the committed warehouse. Production publication should use run-scoped staging and a manifest/pointer or transactional lakehouse tables. The workbook has no arrival timestamps or transaction history, so actual arrival latency cannot be measured. A late update with an old `updated_at` is detected locally only because the adapter compares the full source-row hash; an efficient CDC source requires periodic key reconciliation for equivalent protection.

At 20M+ rows/day, use object storage partitioned by transaction event date (and optionally tenant/region), compact small files, Parquet column pruning/predicate pushdown, and distributed Spark only when measured single-node processing/memory or SLA is exceeded. Use managed orchestration (Airflow/Cloud Composer/MWAA/ADF), catalog/schema registry, CDC, secrets manager, alerting, and lakehouse transactional MERGE. Partition by event date rather than high-cardinality transaction ID; avoid excessive small partitions. No scale benchmark is implemented here.
