# healthcare_dbt

The dbt project of the healthcare enrollment pipeline. See the
[project README](../README.md) for the architecture, how to run it and the
design decisions, and [docs/data_model.md](../docs/data_model.md) for the data
model.

| Folder | Contents |
|---|---|
| `models/staging/` | 7 staging views over `raw` (clean, deduplicate, flag) and `audit/dq_duplicate_log` |
| `models/marts/core/` | 4 SCD2 dimensions and 3 facts, all incremental |
| `models/marts/reporting/` | monthly enrollment and billing marts |
| `tests/` | 3 singular tests (dim_member timeline, mart reconciliation, conflicting duplicates) |
| `macros/` | bookmark table setup, run timestamp, row hashing, report end date |

Before the first build, create the bookmark table:

```bash
dbt deps
dbt run-operation init_etl_control
dbt run --select staging && dbt test --select staging
dbt run --select marts.core && dbt test --select marts.core --indirect-selection cautious
```
