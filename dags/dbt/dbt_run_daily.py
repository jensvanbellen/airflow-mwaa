"""
### Updating the reporting layer and the metrics layer every day.
#### Purpose
Update and test data in the reporting layer and metrics layer tables.
#### Notes
- Trigger dbt jobs.
"""

from datetime import datetime
from datetime import timedelta

from airflow.models import Variable
from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.providers.dbt.cloud.sensors.dbt import DbtCloudJobRunSensor
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup
from airflow.sdk import dag
from airflow_mcd.callbacks import mcd_callbacks


env = Variable.get("env")
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}


@dag(
    dag_id="dbt_run_daily",
    start_date=datetime(2022, 2, 9),
    schedule="45 23 * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=3)},
    doc_md=__doc__,
    tags=["dbt", "reporting", "daily"],
    **dag_callbacks,
)
def dbt_run_daily():
    begin = EmptyOperator(task_id="begin")
    end = EmptyOperator(task_id="end")

    with TaskGroup(
        group_id="transform_dbt_reporting_daily",
        prefix_group_id=False,
        default_args={"dbt_cloud_conn_id": "dbt_cloud_default"},
    ) as transform_dbt_reporting_daily:
        run_dbt_reporting_daily = DbtCloudRunJobOperator(
            task_id="run_dbt_reporting_daily",
            job_id=YOUR_DBT_JOB_ID,
            wait_for_termination=False,
            additional_run_config={"threads_override": 8},
            trigger_rule="all_done",
            retries=0,
            **task_callbacks,
        )

        wait_for_run_dbt_reporting_daily = DbtCloudJobRunSensor(  # noqa: F841
            task_id="wait_for_transform_reporting_daily",
            run_id=run_dbt_reporting_daily.output,
            poke_interval=300,
            timeout=3600,
            retries=2,
            retry_delay=timedelta(minutes=1),
            **task_callbacks,
        )
        run_dbt_reporting_daily >> wait_for_run_dbt_reporting_daily

    with TaskGroup(
        group_id="transform_dbt_tests_daily",
        prefix_group_id=False,
        default_args={"dbt_cloud_conn_id": "dbt_cloud_default"},
    ) as transform_dbt_tests_daily:
        run_dbt_tests_daily = DbtCloudRunJobOperator(
            task_id="run_dbt_tests_daily",
            job_id=YOUR_DBT_JOB_ID,
            wait_for_termination=False,
            additional_run_config={"threads_override": 8},
            retries=0,
            **task_callbacks,
        )

        wait_for_run_dbt_tests_daily = DbtCloudJobRunSensor(  # noqa: F841
            task_id="wait_for_run_dbt_tests_daily",
            run_id=run_dbt_tests_daily.output,
            poke_interval=300,
            timeout=3600,
            retries=2,
            retry_delay=timedelta(minutes=1),
            **task_callbacks,
        )
        run_dbt_tests_daily >> wait_for_run_dbt_tests_daily

    (begin >> transform_dbt_reporting_daily >> transform_dbt_tests_daily >> end)  # noqa: W503


dag = dbt_run_daily()
