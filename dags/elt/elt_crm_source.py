"""
### Updating the data from the CRM in the reporting layer.
#### Purpose
Getting up to date CRM data in our reporting layer.
#### Notes
- Trigger Fivetran CRM connector.
- Trigger CRM dbt jobs.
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
from operators.fivetran import FivetranOperatorWithFallback


env = Variable.get("env")
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}


@dag(
    dag_id="elt_crm_source",
    start_date=datetime(2022, 2, 9),
    schedule="37 2 * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    doc_md=__doc__,
    tags=["elt", "marketing"],
    **dag_callbacks,
)
def elt_crm_source():
    begin = EmptyOperator(task_id="begin")
    end = EmptyOperator(task_id="end")

    extract_and_load_crm = FivetranOperatorWithFallback(
        task_id="fivetran_task",
        connector_id="YOUR_FIVETRAN_CONNECTOR_ID",
        fivetran_conn_id="fivetran_default",
        execution_timeout=timedelta(hours=4),
        **task_callbacks,
    )

    with TaskGroup(
        group_id="transform",
        prefix_group_id=False,
        default_args={"dbt_cloud_conn_id": "dbt_cloud_default"},
    ) as transform:
        transform_crm_dw = DbtCloudRunJobOperator(
            task_id="transform_crm_dw",
            job_id=YOUR_DBT_JOB_ID,
            wait_for_termination=False,
            additional_run_config={"threads_override": 8},
            **task_callbacks,
        )

        wait_for_dw_transformations = DbtCloudJobRunSensor(  # noqa: F841
            task_id="wait_for_dw_transformations",
            run_id=transform_crm_dw.output,
            poke_interval=300,
            timeout=3600,
            retries=2,
            retry_delay=timedelta(minutes=1),
            **task_callbacks,
        )

    (begin >> extract_and_load_crm >> transform >> end)


dag = elt_crm_source()
