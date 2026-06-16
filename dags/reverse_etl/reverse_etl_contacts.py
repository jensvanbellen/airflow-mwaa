"""
### CRM Contacts and Subscriptions reverse ETL
#### Purpose
Runs the CRM Contacts and Subscriptions dbt jobs and syncs data to the CRM via Hightouch.
#### Notes
- Run CRM Contacts dbt job
- Run reverse ETL Customers dbt job
- Sync Contacts to CRM via Hightouch
- Sync Subscriptions to CRM via Hightouch
- Subscriptions sync can take up to 25h; timeout set to 28h to avoid false alerts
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
from operators.hightouch import build_hightouch_sync_task_group


env = Variable.get("env")
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}


@dag(
    dag_id="reverse_etl_contacts",
    start_date=datetime(2022, 2, 9),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=3)},
    doc_md=__doc__,
    tags=["reverse-etl", "crm", "contacts"],
    **dag_callbacks,
)
def reverse_etl_contacts():
    begin = EmptyOperator(task_id="begin")
    end = EmptyOperator(task_id="end")

    with TaskGroup(
        group_id="transform_dbt_crm_contacts",
        prefix_group_id=False,
        default_args={"dbt_cloud_conn_id": "dbt_cloud_default"},
    ) as transform_dbt_crm_contacts:
        run_dbt_crm_contacts = DbtCloudRunJobOperator(
            task_id="run_dbt_crm_contacts",
            job_id=YOUR_DBT_JOB_ID,
            wait_for_termination=False,
            additional_run_config={"threads_override": 8},
            **task_callbacks,
        )
        wait_for_run_dbt_crm_contacts = DbtCloudJobRunSensor(  # noqa: F841
            task_id="wait_for_run_dbt_crm_contacts",
            run_id=run_dbt_crm_contacts.output,
            poke_interval=120,
            timeout=3600,
            retries=2,
            retry_delay=timedelta(minutes=1),
            **task_callbacks,
        )
        run_dbt_crm_contacts >> wait_for_run_dbt_crm_contacts

    with TaskGroup(
        group_id="transform_dbt_reverse_etl_customers",
        prefix_group_id=False,
        default_args={"dbt_cloud_conn_id": "dbt_cloud_default"},
    ) as transform_dbt_reverse_etl_customers:
        run_dbt_reverse_etl_customers = DbtCloudRunJobOperator(
            task_id="run_dbt_reverse_etl_customers",
            job_id=YOUR_DBT_JOB_ID,
            wait_for_termination=False,
            additional_run_config={"threads_override": 8},
            **task_callbacks,
        )

        wait_for_run_dbt_reverse_etl_customers = DbtCloudJobRunSensor(  # noqa: F841
            task_id="wait_for_run_dbt_reverse_etl_customers",
            run_id=run_dbt_reverse_etl_customers.output,
            poke_interval=120,
            timeout=3600,
            retries=2,
            retry_delay=timedelta(minutes=1),
            **task_callbacks,
        )
        run_dbt_reverse_etl_customers >> wait_for_run_dbt_reverse_etl_customers

    # Sync Contacts to CRM via Hightouch
    # Uses split trigger/wait design to avoid Airflow 3 XCom clearing bug in rescheduled sensors
    hightouch_crm_contacts = build_hightouch_sync_task_group(
        task_id="run_hightouch_crm_contacts",
        sync_id="YOUR_HIGHTOUCH_SYNC_ID",
        timeout=14400,
        **task_callbacks,
    )

    # Note: This sync can take up to 25h when there are many changes (CRM API is slow).
    # Timeout is set to 28h to avoid false alerts during large runs.
    # max_active_runs=1 on this DAG serializes runs: a queued DAG run waits until the
    # current subscription sync completes before the trigger task fires a new one.
    hightouch_crm_subscriptions = build_hightouch_sync_task_group(
        task_id="run_hightouch_crm_subscriptions",
        sync_id="YOUR_HIGHTOUCH_SYNC_ID",
        timeout=100800,
        **task_callbacks,
    )

    (
        begin
        >> transform_dbt_crm_contacts
        >> transform_dbt_reverse_etl_customers
        >> hightouch_crm_contacts
        >> hightouch_crm_subscriptions
        >> end
    )


dag = reverse_etl_contacts()
