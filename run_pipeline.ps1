$ErrorActionPreference = "Stop"

Write-Host "=========================================="
Write-Host "Employee Data Pipeline - Runner"
Write-Host "=========================================="

# 1. Download Postgres JDBC driver if missing
$DriverDir = "drivers"
$DriverFile = "$DriverDir\postgresql-42.7.1.jar"
$DriverUrl = "https://jdbc.postgresql.org/download/postgresql-42.7.1.jar"

if (!(Test-Path -Path $DriverDir)) {
    New-Item -ItemType Directory -Path $DriverDir | Out-Null
}

if (!(Test-Path -Path $DriverFile)) {
    Write-Host "[1/5] Downloading PostgreSQL JDBC driver..."
    Invoke-WebRequest -Uri $DriverUrl -OutFile $DriverFile
} else {
    Write-Host "[1/5] PostgreSQL JDBC driver already exists."
}

# 2. Generate Data
Write-Host "[2/5] Generating mock data (employees_raw.csv)..."
python scripts\generate_data.py

# 3. Start Infrastructure
Write-Host "[3/5] Starting PostgreSQL and Spark infrastructure..."
Write-Host "Cleaning up any old containers..."
$TempPref = $ErrorActionPreference
$ErrorActionPreference = "SilentlyContinue"
docker rm -f spark_master spark_worker spark_submit employee_postgres 2>$null
$ErrorActionPreference = $TempPref
docker compose down
docker compose up -d postgres spark-master spark-worker

Write-Host "Waiting for PostgreSQL to be ready..."
Start-Sleep -Seconds 10

# 4. Submit Spark Job
Write-Host "[4/5] Submitting PySpark Job..."
docker compose run --rm spark-submit

Write-Host "[5/5] Pipeline Run Complete!"
Write-Host "You can check the audit log with:"
Write-Host "docker compose exec postgres psql -U spark_user -d employee_db -c `"SELECT * FROM pipeline_audit;`""
