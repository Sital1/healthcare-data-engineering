FROM apache/airflow:3.3.1

# dbt installs into its own virtualenv, not Airflow's Python environment.
# dbt-core and Airflow have known conflicting dependency pins (click,
# jinja2, packaging, etc.) -- installing dbt directly into Airflow's own
# site-packages risks breaking Airflow itself. The BashOperator tasks in
# the DAG call /home/airflow/dbt_venv/bin/dbt by full path, never a bare
# `dbt` command.
USER airflow
RUN python -m venv /home/airflow/dbt_venv && \
    /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core dbt-snowflake