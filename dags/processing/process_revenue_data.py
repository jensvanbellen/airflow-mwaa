"""
### process_data__process_revenue_data
#### Purpose
Runs the payments revenue recognition pipeline to extract, process, and load revenue data.
#### Notes
- Extracts revenue recognition reports for all countries
- Uploads raw reports to S3
- Concatenates reports and loads to Snowflake
- Runs monthly on the 6th day of each month at midnight
- Processes the latest complete month by default
"""

import copy
from datetime import datetime
from datetime import timedelta

from airflow.models import Variable
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag
from airflow_mcd.callbacks import mcd_callbacks


# Airflow Variables
env = Variable.get("env")
account = Variable.get("account")
job_name = "process_data"
python_job_name = "extract_payments_data"

# Conditional Monte Carlo callbacks - only apply in production
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}

awsCluster = Variable.get("awsCluster")
awsNetworkSubnet = Variable.get("awsNetworkSubnet")

# Derive environment suffix for task definitions
awsTaskDefinition = f"{job_name}-{env}-td"
awsContainerName = f"{job_name}-{env}"
AIRFLOW_ECS_OPERATOR_RETRIES = 1

# ECS Args — pattern: launch_type=FARGATE, Variables drive all config lookups
ecs_operator_args_input = {
    "aws_conn_id": "aws_default",
    "launch_type": "FARGATE",
    "cluster": awsCluster,
    "task_definition": awsTaskDefinition,
    "propagate_tags": "TASK_DEFINITION",
    "tags": {"domain": "Finance"},
    "network_configuration": {"awsvpcConfiguration": {"assignPublicIp": "ENABLED", "subnets": [awsNetworkSubnet]}},
    "awslogs_group": "/aws/ecs/" + awsContainerName,
    "awslogs_stream_prefix": awsContainerName + "/" + awsContainerName,
    "overrides": {
        "cpu": "1024",
        "memory": "8192",
        "containerOverrides": [
            {
                "name": awsContainerName,
                "command": ["uv", "run", "/app/process_data/main.py"],
                "environment": [
                    {"name": "JOB_NAME", "value": python_job_name},
                    {"name": "GET_DATA", "value": "1"},
                    {"name": "START_DATE", "value": ""},
                    {"name": "END_DATE", "value": ""},
                    {"name": "SNOWFLAKE_SCHEMA", "value": "payments"},
                ],
            },
        ],
    },
}


# DAG base information
@dag(
    dag_id="process_revenue_data",
    start_date=datetime(2023, 3, 7),
    schedule="7 0 6 * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=30)},
    doc_md=__doc__,
    tags=["processing", "finance", "payments", "monthly"],
    **dag_callbacks,
)
def process_revenue_data():
    """This task runs the payments revenue recognition pipeline."""
    begin = EmptyOperator(task_id="begin")
    end = EmptyOperator(task_id="end")

    ecs_operator_args = copy.deepcopy(ecs_operator_args_input)
    ecs_operator_revenue = EcsRunTaskOperator(
        task_id=f"{job_name}__{python_job_name}",
        retries=AIRFLOW_ECS_OPERATOR_RETRIES,
        retry_delay=timedelta(minutes=30),
        execution_timeout=timedelta(hours=4),
        deferrable=True,
        **ecs_operator_args,
        **task_callbacks,
    )

    (begin >> ecs_operator_revenue >> end)


dag = process_revenue_data()
