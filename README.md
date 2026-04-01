# Employee Data Pipeline

End-to-end data engineering pipeline using **Apache Spark** + **PostgreSQL**, fully containerised with Docker Compose.

---

## Architecture

```
scripts/generate_data.py
        │
        ▼
data/employees_raw.csv  (1 000+ rows, intentional quality issues)
        │
        ▼
┌─────────────────────────────────┐
│  Docker Compose                 │
│                                 │
│  ┌────────────┐  JDBC  ┌──────────────┐
│  │   Spark    │ ──────▶│  PostgreSQL  │
│  │  (master + │        │  employee_db │
│  │   worker)  │        │              │
│  └────────────┘        └──────────────┘
└─────────────────────────────────┘
```

---

## Prerequisites

| Tool | Version |
|------|---------|
| Docker | ≥ 24 |
| Docker Compose | ≥ 2.20 |
| Python | ≥ 3.9 (for data generation) |

Optional: `pip install faker` for richer generated names.

---

## Quick Start

```bash
# Clone / unzip the repository
cd employee-pipeline

# Run everything in one command
bash run_pipeline.sh
```

This script will:
1. Download the PostgreSQL JDBC driver (~1 MB)
2. Generate `data/employees_raw.csv`
3. Start Postgres + Spark via Docker Compose
4. Submit the PySpark job
5. Print summary counts from the database

---

## Project Structure

```
employee-pipeline/
├── docker-compose.yml          # Orchestrates all services
├── run_pipeline.sh             # One-command runner
├── README.md
│
├── scripts/
│   └── generate_data.py        # CSV data generator
│
├── spark/
│   └── employee_pipeline.py    # PySpark ETL job
│
├── sql/
│   └── init.sql                # PostgreSQL schema + views
│
├── data/
│   └── employees_raw.csv       # Generated input (created by runner)
│
└── drivers/
    └── postgresql-42.7.1.jar   # JDBC driver (downloaded by runner)
```

---

## Data Quality Issues Handled

| Issue | Volume | Handling |
|-------|--------|----------|
| Duplicate `employee_id` | ~50 rows | `dropDuplicates(["employee_id"])` |
| Null / empty `employee_id` | ~30 rows | Filter + drop |
| Invalid email formats | ~15% | Regex validation; invalid rows dropped |
| Future `hire_date` | ~3% | Filter `hire_date ≤ today` |
| Salary with `$`, commas, `USD` prefix | all rows | `regexp_replace` → `DecimalType` |
| Mixed-case names | all rows | `initcap()` |
| Mixed-case / alias departments | all rows | `WHEN` mapping → canonical names |
| Inconsistent status values | all rows | `WHEN lower(status)` mapping |
| Null city / address | ~5–9% | Preserved as NULL (non-critical) |

---

## Transformations Applied

| Column | Logic |
|--------|-------|
| `full_name` | `concat_ws(" ", first_name, last_name)` |
| `email_domain` | `split(email, "@")[1]` |
| `age` | `floor(datediff(today, birth_date) / 365.25)` |
| `tenure_years` | `round(datediff(today, hire_date) / 365.25, 1)` |
| `salary_band` | Junior < $50k · Mid $50k–$80k · Senior > $80k |

---

## Database Tables & Views

### `employees_clean` (main table)
23 columns — see `sql/init.sql` for full schema.

### `pipeline_audit`
One row per pipeline run with input/output counts and quality metrics.

### `employees_rejected`
Quarantine table for unrecoverable rows (populated in future incremental runs).

### Views
- `dept_summary` — headcount, avg salary, avg tenure per department
- `salary_band_dist` — distribution across Junior / Mid / Senior bands

---

## Manual Commands

```bash
# Start only infrastructure
docker compose up -d postgres spark-master spark-worker

# Submit Spark job manually
docker compose run --rm spark-submit

# Connect to PostgreSQL
docker compose exec postgres psql -U spark_user -d employee_db

# View department summary
SELECT * FROM dept_summary;

# View audit log
SELECT * FROM pipeline_audit ORDER BY run_id DESC LIMIT 5;

# Stop all services
docker compose down

# Stop and remove volumes (full reset)
docker compose down -v
```

---

## Spark Web UI

Available at **http://localhost:8080** while services are running.

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| `Connection refused` on port 5432 | Wait for `pg_isready` or run `docker compose ps` to check health |
| JDBC driver not found | Run `bash run_pipeline.sh` which downloads it automatically |
| `No module named faker` | `pip install faker` or the generator uses built-in fallback data |
| Spark job OOM | Increase `SPARK_WORKER_MEMORY` in `docker-compose.yml` |
| Port 8080 already in use | Change `"8080:8080"` to `"8081:8080"` in `docker-compose.yml` |
| CSV not found in container | Check volume mount `./data:/opt/spark-data` in `docker-compose.yml` |

---

## Evaluation Checklist

- [x] **Docker** – `docker-compose.yml` with Spark + PostgreSQL, shared network, health checks
- [x] **Data Generation** – 1 000+ rows, Faker-based, all required data quality issues present
- [x] **Spark Cleaning** – null handling, dedup, email validation, future-date removal, salary parsing
- [x] **Spark Transforms** – proper case, age, tenure, salary bands, full_name, email_domain
- [x] **PostgreSQL Schema** – `employees_clean` with PK, UNIQUE, NOT NULL, indexes, trigger
- [x] **Audit Logging** – `pipeline_audit` table written after every run
- [x] **Error Handling** – try/except in main, per-step logging with row counts
- [x] **Documentation** – this README, inline code comments, SQL comments
