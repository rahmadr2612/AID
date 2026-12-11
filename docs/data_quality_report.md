# Data quality report

Profile of the supplied workbook (counts refer to source rows unless noted):

| Measure | Observed |
|---|---:|
| Customers / unique IDs | 7,100 / 7,000 |
| Customer rows in duplicate-key groups | 200 (100 IDs) |
| Transactions / unique IDs | 12,300 / 12,000 |
| Transaction rows in duplicate-key groups | 600 (300 IDs) |
| Branches / unique IDs | 30 / 30 |
| Null transaction amounts | 179 |
| Negative transaction amounts | 84 |
| Invalid customer / branch references | 80 / 80 |
| Inactive branch records / transaction references | 13 / 5,333 |
| Null promo codes | 4,838 (optional field) |
| Mixed currencies | IDR and USD; FX rates absent |

No fully identical duplicate rows were found. The implemented pipeline tags null/nonpositive amounts, unsupported currency, invalid FKs, and invalid dates; collapses repeated business keys deterministically; and excludes inactive masters from current Gold. The current run produced 3,202 Gold facts and 8,798 quarantined unique transaction IDs; most excluded facts are tied to inactive customers and/or branches. See `data/gold/latest_run.json` for run-specific counts. Do not interpret sums across currencies as a single monetary total.
