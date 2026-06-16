"""
### weaviate_collection_knowledge_base
#### Purpose
Ingests knowledge base documents from Google Docs into the Weaviate
KnowledgeBase collection. Fetches the Dynamic Knowledge Base and the
Permanent Knowledge Base docs, chunks them recursively, embeds with
text-embedding-3-large, and batch-uploads to Weaviate.
#### Scheduling Context
- Runs daily at 06:00 UTC so the AI assistant always has fresh knowledge.
- Uses the ai_automations ECS task definition.
- Google service account credentials are pulled from AWS Secrets Manager at runtime.
"""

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

# Conditional Monte Carlo callbacks - only apply in production
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}

job_name = "ai_automations"

awsCluster = Variable.get("awsCluster")
awsNetworkSubnet = Variable.get("awsNetworkSubnet")

awsTaskDefinition = f"{job_name}-{env}-td"
awsContainerName = f"{job_name}-{env}"

AIRFLOW_ECS_OPERATOR_RETRIES = 0

ecs_operator_args = {
    "aws_conn_id": "aws_default",
    "launch_type": "FARGATE",
    "cluster": awsCluster,
    "task_definition": awsTaskDefinition,
    "propagate_tags": "TASK_DEFINITION",
    "tags": {"domain": "KnowledgeBase"},
    "network_configuration": {
        "awsvpcConfiguration": {
            "assignPublicIp": "ENABLED",
            "subnets": [awsNetworkSubnet],
        }
    },
    "awslogs_group": "/aws/ecs/" + awsContainerName,
    "awslogs_stream_prefix": awsContainerName + "/" + awsContainerName,
    "overrides": {
        "cpu": "256",
        "memory": "512",
        "containerOverrides": [
            {
                "name": awsContainerName,
                "command": ["uv", "run", "/app/ai_automations/weaviate_collections/pipeline.py"],
                "cpu": 256,
                "memory": 512,
                "memoryReservation": 512,
                "environment": [
                    {"name": "PIPELINE_COLLECTION", "value": "knowledge_base"},
                    {"name": "PIPELINE_CHUNKER_TYPE", "value": "recursive"},
                    {"name": "PIPELINE_EMBEDDING_MODEL", "value": "text-embedding-3-large"},
                    {
                        "name": "PIPELINE_GOOGLE_SERVICE_ACCOUNT_SECRET",
                        "value": f"/data-platform/{account}/google_service_accounts/knowledge-ingestion",
                    },
                ],
            },
        ],
    },
}


@dag(
    dag_id="weaviate_collection_knowledge_base",
    start_date=datetime(2026, 5, 11),
    schedule="0 6 * * *",
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=3)},
    doc_md=__doc__,
    tags=["weaviate", "knowledge_base", "AI"],
    **dag_callbacks,
)
def weaviate_collection_knowledge_base():
    begin = EmptyOperator(task_id="begin")
    end = EmptyOperator(task_id="end")

    ingest_knowledge_base = EcsRunTaskOperator(
        task_id="ingest_knowledge_base",
        retries=AIRFLOW_ECS_OPERATOR_RETRIES,
        retry_delay=timedelta(seconds=10),
        deferrable=True,
        **ecs_operator_args,
        **task_callbacks,
    )

    begin >> ingest_knowledge_base >> end


dag = weaviate_collection_knowledge_base()
