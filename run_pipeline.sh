#!/bin/bash
set -e

echo "=========================================="
echo "Employee Data Pipeline - Runner"
echo "=========================================="

# 1. Download Postgres JDBC driver if missing
mkdir -p drivers
if [ ! -f "drivers/postgresql-42.7.1.jar" ]; then
    echo "[1/5] Downloading PostgreSQL JDBC driver..."
    curl -o drivers/postgresql-42.7.1.jar https://jdbc.postgresql.org/download/postgresql-42.7.1.jar
else
    echo "[1/5] PostgreSQL JDBC driver already exists."
fi

# 2. Generate Data
echo "[2/5] Generating mock data (employees_raw.csv)..."
python scripts/generate_data.py

# 3. Start Infrastructure
echo "[3/5] Starting PostgreSQL and Spark infrastructure..."
docker compose up -d postgres spark-master spark-worker

echo "Waiting for PostgreSQL to be ready..."
sleep 10 # brief wait for initialization

# 4. Submit Spark Job
echo "[4/5] Submitting PySpark Job..."
docker compose run --rm spark-submit

echo "[5/5] Pipeline Run Complete!"
echo "You can check the audit log with:"
echo "docker compose exec postgres psql -U spark_user -d employee_db -c 'SELECT * FROM pipeline_audit;'"
