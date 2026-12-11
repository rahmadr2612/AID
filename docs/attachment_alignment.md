# Alignment with supplied attachments

The direct user request is to adapt the project code to the two supplied files. Their roles differ:

| Attachment | How it is used | What is not treated as a code instruction |
|---|---|---|
| `Data Engineer Analyst - Study Case.pdf` | Assessment requirements and source facts: three datasets, four incident scenarios, freshness, 10K-to-20M+ growth discussion, and candidate deliverables. | The candidate submission deadline, interview process, and personal-video upload destination are not pipeline behavior. The video is a candidate hand-in item; this repository contains only a fill-in script. |
| Supplied AID architecture deck | Design reference for Bronze/Silver/Gold, source metadata, hybrid incremental processing, lookback, stable-key upsert, commit-safe checkpoint, reconciliation, observability, cloud mapping, and open decisions. | Design targets and examples (including 20M/day scale and cloud service mappings) are not observed performance facts or proof that those cloud systems are deployed. |

## Implemented alignment

- Bronze keeps one immutable Parquet batch per source workbook hash, with source filename/hash and ingestion time.
- The local Excel adapter bootstraps from the complete snapshot, tracks transaction row hashes, uses configured `updated_at` lookback, and upserts changed/new/recent facts by transaction business key.
- Checkpoint, Gold updates, source-row hashes, surrogate-key map, and audit row share a DuckDB transaction. Replaying the same file does not append duplicate Gold business records.
- A source row checksum catches a correction outside the lookback when it is present in the full workbook. Dimension content changes cause impacted facts to be safely reprocessed.
- Every canonical transaction is accepted once or quarantined once. Code checks logical foreign keys before commit; the local DuckDB DDL intentionally omits FK constraints because DuckDB restricts updates to referenced dimension rows.
- Configuration is used for source path, database path, lookback, minimum amount, and accepted currencies. Freshness status and failure markers are locally callable artifacts.

## Design items not implemented as production services

The local XLSX adapter still reads and hashes the full workbook; it is not a CDC connector. Arrival latency cannot be measured without source delivery/arrival metadata. Financial totals cannot be reconciled to an external core-system control total because none was supplied, and IDR/USD totals must stay separate without governed FX. Parquet Gold/Silver exports are full-file snapshots written outside the warehouse transaction. There is no scheduler, notification route, retry/backoff service, schema registry, partitioned scale test, cloud deployment, or 20M/day benchmark. Partial CDC feeds require tombstone/delete semantics before they can replace this full-snapshot adapter.
