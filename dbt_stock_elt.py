from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.datasets import Dataset
from datetime import datetime

# This must match the dataset from your ETL DAG
RAW_PRICES_DATASET = Dataset("snowflake://USER_DB_JELLYFISH/RAW/RAW_PRICES")


DBT_PROJECT_DIR = "/opt/airflow/stock_elt"

with DAG(
    dag_id="dbt_stock_elt",
    description="Run dbt models, tests, and snapshots after ETL loads RAW_PRICES",
    start_date=datetime(2024, 1, 1),
    schedule=[RAW_PRICES_DATASET],   # TRIGGER after ETL finishes
    catchup=False,
    tags=["dbt", "elt"],
) as dag:

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run"
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test"
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot"
    )

    dbt_run >> dbt_test >> dbt_snapshot
