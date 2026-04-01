-- =============================================================================
-- Employee Data Pipeline – Database Initialisation
-- =============================================================================

-- ── Main clean table ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS employees_clean (
    employee_id     INTEGER         PRIMARY KEY,
    first_name      VARCHAR(50)     NOT NULL,
    last_name       VARCHAR(50)     NOT NULL,
    full_name       VARCHAR(100)    NOT NULL,
    email           VARCHAR(100)    UNIQUE NOT NULL,
    email_domain    VARCHAR(50),
    hire_date       DATE            NOT NULL,
    job_title       VARCHAR(100),
    department      VARCHAR(50),
    salary          DECIMAL(10,2),
    salary_band     VARCHAR(20),
    manager_id      INTEGER,
    address         TEXT,
    city            VARCHAR(50),
    state           VARCHAR(2),
    zip_code        VARCHAR(10),
    birth_date      DATE,
    age             INTEGER,
    tenure_years    DECIMAL(3,1),
    status          VARCHAR(20)     DEFAULT 'Active',
    created_at      TIMESTAMP       DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
);

-- ── Pipeline audit / error log ───────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_audit (
    run_id          SERIAL          PRIMARY KEY,
    run_timestamp   TIMESTAMP       DEFAULT CURRENT_TIMESTAMP,
    total_input     INTEGER,
    duplicates_removed INTEGER,
    invalid_emails  INTEGER,
    future_dates    INTEGER,
    null_required   INTEGER,
    total_loaded    INTEGER,
    status          VARCHAR(20),
    notes           TEXT
);

-- ── Rejected / quarantine records ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS employees_rejected (
    rejection_id    SERIAL          PRIMARY KEY,
    raw_data        TEXT,
    rejection_reason VARCHAR(255),
    rejected_at     TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
);

-- ── Department summary view ───────────────────────────────────────────────────
CREATE OR REPLACE VIEW dept_summary AS
SELECT
    department,
    COUNT(*)                                    AS headcount,
    ROUND(AVG(salary)::NUMERIC, 2)              AS avg_salary,
    MIN(salary)                                 AS min_salary,
    MAX(salary)                                 AS max_salary,
    ROUND(AVG(tenure_years)::NUMERIC, 1)        AS avg_tenure_years,
    ROUND(AVG(age)::NUMERIC, 1)                 AS avg_age,
    COUNT(*) FILTER (WHERE salary_band = 'Junior')  AS junior_count,
    COUNT(*) FILTER (WHERE salary_band = 'Mid')     AS mid_count,
    COUNT(*) FILTER (WHERE salary_band = 'Senior')  AS senior_count
FROM employees_clean
GROUP BY department
ORDER BY headcount DESC;

-- ── Salary band distribution view ────────────────────────────────────────────
CREATE OR REPLACE VIEW salary_band_dist AS
SELECT
    salary_band,
    COUNT(*)                                    AS headcount,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM employees_clean
GROUP BY salary_band
ORDER BY headcount DESC;

-- ── Trigger: auto-update updated_at ──────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_employees_updated_at ON employees_clean;
CREATE TRIGGER trg_employees_updated_at
    BEFORE UPDATE ON employees_clean
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- ── Indexes for common query patterns ────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_emp_department ON employees_clean(department);
CREATE INDEX IF NOT EXISTS idx_emp_status      ON employees_clean(status);
CREATE INDEX IF NOT EXISTS idx_emp_salary_band ON employees_clean(salary_band);
CREATE INDEX IF NOT EXISTS idx_emp_hire_date   ON employees_clean(hire_date);
CREATE INDEX IF NOT EXISTS idx_emp_manager     ON employees_clean(manager_id);
