# Healthcare data engineering projects

The same health-insurance enrollment pipeline built twice, first by hand in
SQL and then with modern tooling. Both use the same synthetic source data:
members, employer groups, plans, enrollments, monthly premium bills,
primary-care providers and PCP assignments, generated with deliberate quality
problems (duplicates, orphan references, invalid values, impossible dates).

| Project | Stack | What it covers |
|---|---|---|
| **[healthcare_dbtpipeline/](healthcare_dbtpipeline/README.md)** (main) | dlt, dbt, Airflow 3, Postgres, Docker | incremental ELT driven by a bookmark table, SCD2 dimensions rebuilt from history, late and out-of-order data, idempotency checks, backfills, data-quality gates, six Airflow DAGs |
| [healthcare_sqlpipeline/](healthcare_sqlpipeline/) | Python, Postgres stored procedures, cron | the first version: staging, SCD2 dimensions, facts, marts and DQ checks as hand-written stored procedures, run with Docker Compose and a daily cron job |

Start with the [main project's README](healthcare_dbtpipeline/README.md) and its
[data model](healthcare_dbtpipeline/docs/data_model.md).

The source data is generated, not committed:

```bash
cd healthcare_sqlpipeline
pip install -r requirements.txt
python generate_enrollment_data.py      # writes data/enrollment/*.parquet
```
