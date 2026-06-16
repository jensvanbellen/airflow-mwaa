# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Development Commands

### Setup
```bash
uv sync                    # Install dependencies
pre-commit install         # Set up pre-commit hooks
```

### Linting and Formatting
```bash
uvx ruff format --check .  # Check formatting
uvx ruff check .           # Run linter
uvx ruff format .          # Format code
uvx ruff check --fix .     # Auto-fix lint issues
pre-commit run --all-files # Run all pre-commit hooks
```

### Testing
```bash
uv run pytest -q                        # Quick test run
uv run pytest unittests/* -v           # All unit tests (verbose)
uv run pytest unittests/test_dag_imports.py -q  # Test DAG imports only
```

### Shortcuts (poethepoet)
```bash
poe fmt   # ruff format
poe lint  # ruff check --fix
poe test  # pytest
poe all   # fmt + lint + test
```

### Local Airflow Development
```bash
echo "AIRFLOW_UID=$(id -u)" > .env   # one-time, sets host UID for volume perms
docker compose up -d                  # Airflow 3.0.6 stack matching MWAA
# UI: http://localhost:8080 (login: airflow / airflow)
docker compose down                   # stop
docker compose down -v                # stop and wipe DB
```

DAG Variables (`env`, `account`, `awsCluster`, `awsNetworkSubnet`, `awsRegionName`) are injected via `AIRFLOW_VAR_*` env vars in `docker-compose.yaml`. Connections are NOT provisioned — add them via the UI if you need to call dbt Cloud, Fivetran, Hightouch, etc. from a local run.

### Validation Sequence (matches CI)
```bash
uv sync && uvx ruff format --check . && uvx ruff check . && uv run pytest -q
```

## Production Environment

### AWS MWAA (Managed Workflows for Apache Airflow)

This repository deploys to **AWS Managed Workflows for Apache Airflow (MWAA)**, not a self-hosted Airflow instance.

**Current state:**
- **Production runtime:** Airflow 3.0.6 on MWAA

**MWAA-specific considerations:**
- Python dependencies must be compatible with MWAA's constraint files
- [requirements_airflow/requirements.txt](requirements_airflow/requirements.txt) contains MWAA-specific extras (uses Airflow 3.0.6 constraints for Python 3.12)
- MWAA manages infrastructure (webserver, scheduler, workers) - we only deploy code
- Connections and Variables are managed via AWS Secrets Manager / startup script
- MWAA limits: max DAG file size, execution role permissions, network access

**Deployment process:**
- **Trigger:** Manual GitHub Actions workflow — `workflow_dispatch` with environment selection
- **Authentication:** GitHub OIDC → AWS IAM role assumption (no long-lived credentials)
- **IAM role pattern:** `{environment}-github-actions-airflow-sync-{environment}`
- **S3 sync targets:**
  ```
  s3://{bucket}/airflow/dags_airflow/         ← dags/  (includes dags/_config/variables.json)
  s3://{bucket}/airflow/requirements_airflow/ ← requirements_airflow/
  s3://{bucket}/airflow/config/               ← config/startup.sh
  s3://{bucket}/airflow/plugins/              ← plugins/plugins.zip
  ```
- **MWAA refresh:** Automatically detects S3 updates and refreshes DAGs (typically within 30-60 seconds)

**Multi-environment setup:**
- Multiple environments supported (production, staging, dev, etc.)
- Environment selected via GitHub Actions UI when manually triggering deployment
- Each environment has its own:
  - MWAA instance
  - S3 bucket (stored in SSM: `/environments/{env}/mwaa/s3/AIRFLOW_AWS_S3_BUCKET`)
  - IAM roles and AWS account configuration

### Airflow 3.x Notes

The codebase runs **Airflow 3.0.6**. Key things to know:

- `DummyOperator` removed → use `EmptyOperator` (already migrated)
- Many core operators moved to `apache-airflow-providers-standard` package
- Pendulum 3.x included (no longer need to pin 2.1.2)
- `boto3`, `requests`, `setuptools` now bundled in Airflow core (not in requirements)
- Package patching for third-party providers (`airflow-mcd`, `airflow-provider-hightouch`) is handled in `plugins/__init__.py`

### Operational Details

**Variable Management:**
Two methods for managing Airflow Variables:

1. **Startup script** ([config/startup.sh](config/startup.sh)): Runs on MWAA startup
   - Reads `dags/_config/variables.json` deployed alongside the DAGs
   - Automatically sets variables using Python inline script
   - Example variables: `env`, `account`, `AwsNetworkSubnet`, `AwsCluster`, `AwsRegionName`

2. **Bootstrap DAG**: Manual trigger
   - Similar functionality as a triggerable DAG
   - Useful for updating variables without restarting MWAA

**Environment-specific variables:**
- Variable definitions live in [dags/_config/variables.json](dags/_config/variables.json)
- The `_config/` directory is excluded from Airflow's DAG scanner (leading underscore)

**Secrets Management:**
- **Never** store secrets in `variables.json`
- Use AWS Secrets Manager for sensitive data (API keys, tokens, credentials)
- Job-specific secrets follow pattern: `/data-platform/{account}/{job_name}`
- All Airflow connections (`dbt_cloud`, `fivetran_default`, `hightouch_default`, `mcd_gateway_default_session`) are stored in Secrets Manager (not configured via MWAA UI)
- MCD gateway host must be `https://integrations.getmontecarlo.com`

**MWAA Configuration:**
- **Startup script:** Configured in MWAA environment settings to point to `s3://{bucket}/airflow/config/startup.sh`
- **DAGs folder:** `s3://{bucket}/airflow/dags_airflow/`
- **Plugins folder:** `s3://{bucket}/airflow/plugins/`
- **Requirements file:** `s3://{bucket}/airflow/requirements_airflow/requirements.txt`

**Monitoring and Observability:**
- **Monte Carlo Data** integration via `airflow-mcd` package
- Apply callbacks **only in production** — see Monte Carlo Integration section below
- CloudWatch Logs for Airflow scheduler/webserver and ECS task execution

## Repository Architecture

### Directory Structure
```
dags/
├── dbt/               # dbt Cloud DAGs (DbtCloudRunJobOperator)
├── elt/               # Fivetran ELT pipelines (FivetranOperator)
├── reverse_etl/       # Hightouch reverse ETL (HightouchTriggerSyncOperator)
├── processing/        # ECS/Fargate data processing jobs
├── weaviate/          # AI/vector DB ingestion pipelines
├── _config/           # variables.json — excluded from DAG scanner (leading _)
└── _utils/            # helper.py — excluded from DAG scanner (leading _)

config/
├── startup.sh         # MWAA startup script (bootstraps Airflow Variables)

plugins/               # Custom operators, hooks, helpers; patching for 3rd-party providers
requirements_airflow/  # MWAA requirements.txt with constraint file
unittests/             # Test suites
```

### DAG Patterns

#### 1. Fivetran → dbt → Hightouch Pattern
Used for data warehouse pipelines. Example: [dags/elt/elt_crm_source.py](dags/elt/elt_crm_source.py)

**Pattern:**
1. Use `TaskGroup` to organize dbt Cloud jobs
2. Run dbt job with `DbtCloudRunJobOperator` (set `wait_for_termination=False`)
3. Wait with `DbtCloudJobRunSensor` (pass `run_id` from previous step's output)
4. Chain with Hightouch syncs using `HightouchTriggerSyncOperator`
5. Use `EmptyOperator` for begin/end markers

**Key conventions:**
- Set `dbt_cloud_conn_id` in TaskGroup `default_args`
- Override threads with `additional_run_config={"threads_override": 8}`
- Apply Monte Carlo callbacks conditionally (prod only) — see Monte Carlo section
- Use dependency chains for sequential execution, parallel branches for independent paths

#### 2. ECS/Fargate Pattern
For custom Python jobs running in containers. Example: [dags/processing/process_revenue_data.py](dags/processing/process_revenue_data.py)

**Pattern:**
1. Read Airflow Variables at module level: `env`, `account`, `awsCluster`, `awsNetworkSubnet`
2. Derive task definition and container names: `awsTaskDefinition = f"{job_name}-{env}-td"`
3. Build `ecs_operator_args` dict with:
   - `launch_type="FARGATE"`
   - Network configuration with VPC subnets from `awsNetworkSubnet`
   - Container overrides (environment variables, command)
   - CloudWatch logs configuration using container name
4. Use `EcsRunTaskOperator` to execute
5. Use `copy.deepcopy()` if reusing args for multiple tasks

**Key details:**
- Airflow Variables (`env`, `account`, `awsCluster`, `awsNetworkSubnet`) drive all config lookups
- Task definition naming: `{job_name}-{env}-td`
- Container name: `{job_name}-{env}`
- Secrets follow pattern: `/data-platform/{account}/{job_name}`

#### 3. TaskFlow API Pattern
Modern Python-based DAGs using `@task` decorator.

### Critical Rules and Constraints

#### Airflow Version Compatibility
- **Airflow version: 3.0.6**
- Do NOT downgrade or change Airflow version without testing against MWAA constraints
- Provider packages pinned in [pyproject.toml](pyproject.toml) — check before adding new ones

#### Import Rules
- **ALWAYS** use `airflow.providers.standard.operators.empty.EmptyOperator` (NOT `DummyOperator`, NOT `airflow.operators.empty`)
- **Fivetran provider:** Use `fivetran_provider_async` import path (package: `airflow-provider-fivetran-async`)
  - Correct: `from fivetran_provider_async.operators import FivetranOperator`
  - Wrong: `from airflow_provider_fivetran_async import ...`
- **Hightouch provider:** `from airflow_provider_hightouch.operators.hightouch import HightouchTriggerSyncOperator`
- Validate all DAG imports with `uv run pytest unittests/test_dag_imports.py`

#### Fivetran Sync Verification
When verifying a Fivetran sync completed successfully, check `succeeded_at` timestamp (more reliable than `sync_state`). Compare with `failed_at` — if `failed_at > succeeded_at`, raise `AirflowException`.

Reference test: [unittests/test_fivetran_verification.py](unittests/test_fivetran_verification.py)

#### Monte Carlo Integration
**Apply callbacks conditionally — only in production** to avoid noise in dev/staging:
```python
from airflow_mcd.callbacks import mcd_callbacks

env = Variable.get("env")
dag_callbacks = mcd_callbacks.dag_callbacks if env == "prod" else {}
task_callbacks = mcd_callbacks.task_callbacks if env == "prod" else {}

@dag(**dag_callbacks)
def my_dag():
    task = SomeOperator(
        task_id="my_task",
        **task_callbacks
    )
```

### Testing Strategy

#### Import Tests
[unittests/test_dag_imports.py](unittests/test_dag_imports.py) validates all DAG files can be imported without errors. Uses mocks for:
- `boto3.client` (SSM, Secrets Manager)
- `boto3.resource`
- `airflow.models.Variable.get`

Directories prefixed with `_` (e.g., `_config/`, `_utils/`) are excluded from the DAG scanner.

Run this test early to catch import issues before deployment.

#### Unit Tests
Focus on business logic (e.g., Fivetran verification, data processing). Use standard `unittest` with mocking for external dependencies.

### Code Quality Standards

**Ruff configuration** ([pyproject.toml](pyproject.toml)):
- Line length: 155 characters
- Import sorting: single-line imports with 2 blank lines after imports
- Docstring convention: Google style
- Max complexity: 10
- **AIR rules disabled** — they incorrectly suggest migrating to `airflow.sdk` (Task SDK), which is wrong for DAG authoring. DAGs use `airflow.decorators` and `airflow.models`.

**Excluded files:**
- `plugins/sitecustomize.py` is excluded from Ruff checks

### MWAA Airflow CLI

The `mwaa` command wraps the AWS MWAA CLI proxy API and lets you run Airflow CLI commands against live MWAA environments. It is a **custom shell function** that can be added to your shell config.

**Usage:**
```bash
mwaa [-e dev|prod] <airflow subcommand>   # -e defaults to dev
```

**Prefer this over guessing from logs for live debugging** — it queries the live environment directly.

**Key commands for debugging:**
```bash
# List recent runs for a DAG
mwaa dags list-runs reverse_etl_contacts

# Check state of a specific DAG run
mwaa dags state reverse_etl_contacts <run_id>

# Check state of a specific task instance
mwaa tasks state reverse_etl_contacts <run_id> run_hightouch_crm_contacts_wait

# Why won't a task run?
mwaa tasks failed-deps reverse_etl_contacts <run_id> <task_id>

# List all DAGs (and pause state)
mwaa dags list

# Read an Airflow variable
mwaa variables get env

# Prod environment
mwaa -e prod dags list-runs reverse_etl_contacts
```

**MWAA CLI proxy quirks (Airflow 3):**
- Body sent to proxy is the subcommand only — NO `airflow` prefix (the function handles this)
- Use positional args, not flags: `dags list-runs <dag_id>` not `dags list-runs -d <dag_id>`
- Token expires quickly — each `mwaa` call fetches a fresh token automatically
- Infrastructure commands (webserver, scheduler, worker, user management) are blocked by MWAA

### AWS Integration Notes

**Variable pattern:**
- `env` = environment identifier (e.g., "prod", "dev")
- `account` = AWS account identifier (e.g., "prod", "nonprod")
- `awsCluster` = ECS cluster name
- `awsNetworkSubnet` = VPC subnet for Fargate tasks

**Secrets Manager:**
- Job-specific secrets: `/data-platform/{account}/{job_name}`
- Airflow connections: managed via Secrets Manager backend (not MWAA UI)

### Common Troubleshooting

**Import errors in CI:** Run `uv run pytest unittests/test_dag_imports.py -q` locally. Check for:
- Incorrect provider imports (e.g., wrong Fivetran/Hightouch package name)
- Missing mocks for AWS services
- Wrong `EmptyOperator` import path (must be `airflow.providers.standard.operators.empty`)

**MySQL client build failures:** Install system dependencies:
```bash
sudo apt-get install -y pkg-config default-libmysqlclient-dev build-essential
```

**Provider version conflicts:** Check [pyproject.toml](pyproject.toml) dependencies against Airflow 3.0.6 constraint file.

**ECS task definition not found:** Task def naming is `{job_name}-{env}-td`. Verify the definition exists in the target AWS account/region.
