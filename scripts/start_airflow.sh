#!/bin/bash
set -e

# Navigate to the project root
cd "$(dirname "$0")/.."

# Activate existing Python environment
source .venv/bin/activate

# Use our existing Airflow database and DAGs
export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"

# Disable example DAGs
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Configure Codespaces proxy
export AIRFLOW__WEBSERVER__BASE_URL="https://${CODESPACE_NAME}-8080.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN}"
export AIRFLOW__WEBSERVER__ENABLE_PROXY_FIX=True

# Start Airflow
airflow standalone