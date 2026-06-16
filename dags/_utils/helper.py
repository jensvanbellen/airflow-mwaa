import json

import boto3
import requests
from loguru import logger


def create_dbt_job(job_config):
    """
    Creates a dbt Cloud Job
    Returns:
        job_id: the job_id of a unique dbt job
    """
    try:
        secrets_manager = boto3.client(service_name="secretsmanager", region_name="YOUR_AWS_REGION")
    except Exception as e:
        logger.error(f"Couldn't connect to secrets manager: {e}")
        return

    dbt_credentials = secrets_manager.get_secret_value(SecretId="prod/dbt/reporting_job")
    dbt_credentials_dict = json.loads(dbt_credentials["SecretString"])

    token = dbt_credentials_dict["token"]
    account_id = dbt_credentials_dict["account_id"]

    url = f"https://cloud.getdbt.com/api/v2/accounts/{account_id}/jobs/"
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Token {token}",
    }
    body = {
        "id": "null",
        "account_id": "YOUR_DBT_ACCOUNT_ID",
        "project_id": "YOUR_DBT_PROJECT_ID",
        "environment_id": "YOUR_DBT_ENVIRONMENT_ID",
        "name": "Customers run",
        "dbt_version": "null",
        "triggers": {"github_webhook": False, "schedule": False},
        "execute_steps": ["dbt run -s customers+", "dbt test -s customers+"],
        "settings": {"threads": 4, "target_name": "prod"},
        "state": 1,
        "schedule": {
            "date": {"type": "every_day"},
            "time": {"type": "every_hour", "interval": 12},
        },
    }

    response = requests.post(url, json=body, headers=headers)
    response.raise_for_status()
    r = response.json()

    if r["status"]["code"] != 200:
        raise ConnectionError(f"http_code: {r['status']['code']}, user_message: {r['status']['user_message']}")
