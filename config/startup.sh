#!/bin/bash

set -e

echo "Starting MWAA startup script..."

# =============================================================================
# Bootstrap Airflow Variables from JSON file
# =============================================================================
# Note: Package patching for Airflow 3.x compatibility is done in plugins/__init__.py
# because this startup script runs BEFORE pip installs packages from requirements.txt.

echo "Bootstrapping Airflow Variables..."
python3 << 'EOF'
import json
from pathlib import Path
from airflow.models import Variable

VARIABLES_PATH = Path("/usr/local/airflow/config/variables.json")

try:
    with VARIABLES_PATH.open() as f:
        data = json.load(f)

    for key, value in data.items():
        Variable.set(key, value, serialize_json=isinstance(value, (dict, list)))
        print(f"Set variable: {key}")

    print(f"Successfully bootstrapped {len(data)} variables")
except FileNotFoundError:
    print(f"Warning: Variables file not found at {VARIABLES_PATH}")
except Exception as e:
    print(f"Error bootstrapping variables: {e}")
    raise

EOF

echo "MWAA startup script completed successfully"
