# airflow-mwaa

Production Airflow 3 on AWS MWAA — custom operators, multi-environment ECS/Fargate, dbt Cloud integration, Hightouch reverse ETL, and AI pipeline orchestration.

## Stack

- **Airflow 3.0.6** on AWS MWAA (Managed Workflows for Apache Airflow)
- **ECS/Fargate** for containerized data processing jobs
- **dbt Cloud** for data transformation (DbtCloudRunJobOperator + DbtCloudJobRunSensor)
- **Fivetran** for ELT (custom operator with transient API failure handling)
- **Hightouch** for reverse ETL syncs to CRM (custom operator with Airflow 3 XCom fix)
- **Monte Carlo** for data observability (conditional prod-only callbacks)
- **Weaviate** for vector DB ingestion (AI knowledge base pipeline via ECS)

## Interesting Engineering

### Custom Hightouch Operator — Airflow 3 XCom Bug Fix
`plugins/operators/hightouch.py` implements a split trigger/wait design for Hightouch syncs.

In Airflow 3, the executor clears all XCom entries for the *current* task before every execution (including reschedule pokes). A combined trigger+poll sensor therefore loses the sync run ID on every poke and starts a new sync each time.

The fix: a dedicated trigger task writes the sync run ID to XCom and completes immediately (`retries=0`, so its XCom is never cleared). The wait sensor reads the *trigger task's* XCom on each poke — untouched by the wait sensor's own clearing cycle.

### Custom Fivetran Operator — Transient API Failure Fallback
`plugins/operators/fivetran.py` subclasses `FivetranOperator` to handle transient Fivetran API errors that fire `status=error` with an empty message even when the underlying sync completed. The fallback calls the Fivetran API directly, checks `succeeded_at` vs `failed_at` and run start time, and only raises if the sync genuinely failed.

### Multi-Environment Setup
Airflow Variables (`env`, `account`, `awsCluster`, `awsNetworkSubnet`) drive all environment-specific config. Task definitions follow the pattern `{job_name}-{env}-td`. A startup script bootstraps variables from `dags/_config/variables.json` on MWAA startup.

### Conditional Monte Carlo Callbacks
Data observability callbacks are applied only in production to avoid noise in dev/staging:
```python
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}
```

### Airflow 3.x Provider Compatibility Patches
`plugins/__init__.py` and `plugins/sitecustomize.py` patch third-party providers (`airflow-mcd`, `airflow-provider-hightouch`, `airflow-provider-fivetran-async`) for Airflow 3.x compatibility at both plugin load time and Task SDK worker startup.

## Structure

```
dags/
├── dbt/            # dbt Cloud transformation jobs
├── elt/            # Fivetran ELT pipelines
├── reverse_etl/    # Hightouch reverse ETL to CRM
├── processing/     # ECS/Fargate data processing (payments, etc.)
├── weaviate/       # AI vector DB ingestion pipelines
├── _config/        # variables.json (excluded from DAG scanner)
└── _utils/         # helper utilities (excluded from DAG scanner)
plugins/
├── operators/      # HightouchSyncRunSensor, FivetranOperatorWithFallback
├── hooks/          # SlackWebhookHook
└── sitecustomize.py  # Task SDK worker patches
config/startup.sh   # MWAA startup: bootstraps Airflow Variables from JSON
unittests/          # pytest suite: DAG imports, validation, operator unit tests
```

## Local Dev

```bash
uv sync
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d
# UI at http://localhost:8080 (airflow / airflow)
```

Variables are pre-injected via `AIRFLOW_VAR_*` env vars. Add connections via the UI for actual external calls.

Run tests:
```bash
uv run pytest unittests/ -v
```

## License

Licensed under the [Apache License 2.0](LICENSE). This repository contains
Apache Airflow-derived material; see [NOTICE](NOTICE) for attribution.
