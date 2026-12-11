# Data dictionary and observed profile

Source sheets: `customers` (7,100 rows / 12 columns), `transactions` (12,300 / 14), `branches` (30 / 8). Key candidates: customer_id, transaction_id, branch_id. Transaction event/update timestamps are transaction_date and updated_at. Amount is numeric with nulls and negative values; currencies contain IDR and USD. The workbook is a snapshot, not an event log.

| Field | Grain / meaning | Rule |
|---|---|---|
| fact_transactions.transaction_id_bk | One canonical source transaction | unique business key |
| customer_sk, branch_sk | Stable surrogate dimension references | persisted in `surrogate_key_map`; resolved against one active master row |
| date_sk | YYYYMMDD event date | derived from transaction_date |
| amount, currency | Transaction amount in source currency | positive amount; never sum across currencies |
| updated_at | Source last update timestamp | overlap watermark candidate |

Customer duplicates use latest source row as deterministic fallback because the file has no customer update timestamp; conflicts are reported and should be resolved with a source-authoritative update/version timestamp in production. Transaction duplicates select latest updated_at; equal timestamps use stable source row order. Inactive customers and branches are excluded from Gold and tagged in quarantine. This is a conservative current-active reporting policy; historical reporting should use SCD2 effective dates, which the snapshot does not provide. New surrogate keys are namespaced deterministic hashes and collision-checked; persisted mappings preserve prior assignments across runs.
