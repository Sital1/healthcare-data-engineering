FROM apache/airflow:3.3.1

# dbt installs into its own virtualenv, not Airflow's Python environment.
# dbt-core and Airflow have known conflicting dependency pins (click,
# jinja2, packaging, etc.) -- installing dbt directly into Airflow's own
# site-packages risks breaking Airflow itself. The BashOperator tasks in
# the DAG call /home/airflow/dbt_venv/bin/dbt by full path, never a bare
# `dbt` command.
USER airflow
RUN python -m venv /home/airflow/dbt_venv && \
    /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core dbt-postgres

# The ingest package (scripts/ingest/) installs into its OWN virtualenv for the
# same reason as dbt_venv: dlt / pandas / pyarrow pin click, urllib3, pyarrow,
# etc. against Airflow. The DAG's ingest tasks call
# /home/airflow/ingest_venv/bin/python by full path. Versions pinned to the
# host repo venv so container and local behaviour match.
#
# psycopg2-binary is listed explicitly rather than left to dlt[postgres]:
# postgres_io.py imports psycopg2 directly for the validate / watermark
# helpers, which do not go through dlt at all.
RUN python -m venv /home/airflow/ingest_venv && \
    /home/airflow/ingest_venv/bin/pip install --no-cache-dir \
      "dlt[postgres]==1.30.0" \
      "pandas==3.0.5" \
      "psycopg2-binary==2.9.12" \
      "pyarrow==25.0.1"
