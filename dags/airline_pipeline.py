from datetime import datetime, timedelta

import requests
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.sdk import BaseHook, Param, dag, task

from download_flights import check_file, download_flights

NOTEBOOKS = "/Workspace/Users/karan2002c@gmail.com/airline"
VOLUME = "/Volumes/workspace/airline_bronze/landing/flights"


def notebook_step(name, notebook):
    return DatabricksSubmitRunOperator(
        task_id=name,
        tasks=[
            {
                "task_key": name,
                "notebook_task": {
                    "notebook_path": f"{NOTEBOOKS}/{notebook}",
                    "base_parameters": {"period": "{{ ti.xcom_pull(task_ids='pick_period') }}"},
                },
            }
        ],
    )


@dag(
    schedule="0 6 5 * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"period": Param("", type="string", description="YYYY-MM, or empty for the latest")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def airline_pipeline():
    @task
    def pick_period(**context):
        chosen = context["params"]["period"]
        if chosen:
            return datetime.strptime(chosen, "%Y-%m").strftime("%Y-%m")
        today = context["dag_run"].run_after
        months = today.year * 12 + today.month - 1 - 3
        return f"{months // 12}-{months % 12 + 1:02d}"

    @task
    def download(period):
        path = download_flights(period)
        print(f"{check_file(path)} rows")
        return str(path)

    @task
    def upload(path, period):
        conn = BaseHook.get_connection("databricks_default")
        host = conn.host.removeprefix("https://").strip("/")
        with open(path, "rb") as f:
            response = requests.put(
                f"https://{host}/api/2.0/fs/files{VOLUME}/flights_{period}.csv",
                params={"overwrite": "true"},
                headers={"Authorization": f"Bearer {conn.password}"},
                data=f,
                timeout=(10, 900),
            )
        response.raise_for_status()

    period = pick_period()
    uploaded = upload(download(period), period)

    bronze = notebook_step("bronze", "01_bronze")
    silver = notebook_step("silver", "02_silver")
    gold = notebook_step("gold", "03_gold")
    checks = notebook_step("checks", "04_checks")

    uploaded >> bronze >> silver >> gold >> checks


airline_pipeline()