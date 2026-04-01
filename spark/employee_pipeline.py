"""
employee_pipeline.py
════════════════════
End-to-end PySpark pipeline:
  1. Read  employees_raw.csv
  2. Clean – handle nulls, duplicates, invalid emails, future dates, bad salary
  3. Transform – standardise names, calculate age/tenure, assign salary bands
  4. Enrich  – full_name, email_domain
  5. Load  – write to PostgreSQL employees_clean table
  6. Audit – log counts and quality metrics

Run inside Docker via spark-submit (see docker-compose.yml).
"""

import re
import logging
from datetime import date

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DateType, DecimalType
)

# ── Logging setup ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("employee_pipeline")

# ── Constants ─────────────────────────────────────────────────────────────────
POSTGRES_URL  = "jdbc:postgresql://postgres:5432/employee_db"
POSTGRES_PROPS = {
    "user":   "spark_user",
    "password": "spark_pass",
    "driver": "org.postgresql.Driver",
}
RAW_CSV_PATH = "/opt/spark-data/employees_raw.csv"
TODAY        = date.today()


# ─────────────────────────────────────────────────────────────────────────────
# 1. SparkSession
# ─────────────────────────────────────────────────────────────────────────────
def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("EmployeeDataPipeline")
        .config("spark.sql.shuffle.partitions", "4")          # small dataset
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .getOrCreate()
    )


# ─────────────────────────────────────────────────────────────────────────────
# 2. Read
# ─────────────────────────────────────────────────────────────────────────────
def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """
    Read CSV with inferred schema. All fields come in as strings so we can
    apply custom cleaning before casting.
    """
    log.info(f"Reading raw CSV: {path}")
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")      # keep everything as string
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(path)
    )
    count = df.count()
    log.info(f"Raw rows read: {count}")
    return df


# ─────────────────────────────────────────────────────────────────────────────
# 3. Clean
# ─────────────────────────────────────────────────────────────────────────────
EMAIL_RE = r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$"

def clean(df: DataFrame):
    """Apply all data-quality rules; return cleaned df + metrics dict."""
    metrics = {}
    metrics["input_count"] = df.count()

    # ── 3.1 Drop rows with null/empty employee_id ──────────────────────────
    df = df.filter(
        F.col("employee_id").isNotNull() &
        (F.trim(F.col("employee_id")) != "")
    )
    log.info(f"After null employee_id drop: {df.count()}")

    # ── 3.2 Cast employee_id to integer (drop non-numeric) ────────────────
    df = df.withColumn("employee_id", F.col("employee_id").cast(IntegerType()))
    df = df.filter(F.col("employee_id").isNotNull())

    # ── 3.3 Remove duplicates – keep first occurrence by employee_id ───────
    before_dedup = df.count()
    df = df.dropDuplicates(["employee_id"])
    metrics["duplicates_removed"] = before_dedup - df.count()
    log.info(f"Employee ID duplicates removed: {metrics['duplicates_removed']}")

    # ── 3.4 Standardise names to Proper Case ──────────────────────────────
    df = (
        df
        .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
        .withColumn("last_name",  F.initcap(F.trim(F.col("last_name"))))
    )
    # Drop rows where required name fields are still null after clean
    before_name = df.count()
    df = df.filter(
        F.col("first_name").isNotNull() & (F.trim(F.col("first_name")) != "") &
        F.col("last_name").isNotNull()  & (F.trim(F.col("last_name"))  != "")
    )
    metrics["null_required"] = before_name - df.count()

    # ── 3.5 Email: lowercase and validate ─────────────────────────────────
    df = df.withColumn("email", F.lower(F.trim(F.col("email"))))
    before_email = df.count()
    valid_email_df  = df.filter(F.col("email").rlike(EMAIL_RE))
    invalid_email_df = df.filter(~F.col("email").rlike(EMAIL_RE))
    metrics["invalid_emails"] = invalid_email_df.count()
    log.info(f"Invalid emails dropped: {metrics['invalid_emails']}")
    df = valid_email_df     # drop rows with unrecoverable emails
    
    # Deduplicate again by email now that they are lowercased
    before_email_dedup = df.count()
    df = df.dropDuplicates(["email"])
    email_dups = before_email_dedup - df.count()
    metrics["duplicates_removed"] += email_dups
    log.info(f"Email duplicates removed: {email_dups}")
    log.info(f"Total duplicates removed: {metrics['duplicates_removed']}")


    # ── 3.6 Salary: strip $, commas, USD prefix → decimal ─────────────────
    df = (
        df
        .withColumn(
            "salary",
            F.regexp_replace(F.col("salary"), r"[^\d.]", "").cast(DecimalType(10, 2))
        )
    )
    # Drop rows where salary couldn't be parsed (remain null)
    df = df.filter(F.col("salary").isNotNull())

    # ── 3.7 Parse dates ───────────────────────────────────────────────────
    df = (
        df
        .withColumn("hire_date",  F.to_date(F.col("hire_date"),  "yyyy-MM-dd"))
        .withColumn("birth_date", F.to_date(F.col("birth_date"), "yyyy-MM-dd"))
    )
    # Drop rows where hire_date couldn't be parsed
    df = df.filter(F.col("hire_date").isNotNull())

    # ── 3.8 Remove future hire_dates ──────────────────────────────────────
    before_future = df.count()
    df = df.filter(F.col("hire_date") <= F.lit(str(TODAY)))
    metrics["future_dates"] = before_future - df.count()
    log.info(f"Future hire_dates removed: {metrics['future_dates']}")

    # ── 3.9 Standardise status → title case ───────────────────────────────
    df = df.withColumn(
        "status",
        F.when(F.lower(F.trim(F.col("status"))).isin("active"),       "Active")
         .when(F.lower(F.trim(F.col("status"))).isin("inactive"),      "Inactive")
         .when(F.lower(F.trim(F.col("status"))).isin("terminated"),    "Terminated")
         .when(F.lower(F.trim(F.col("status"))).isin("on leave"),      "On Leave")
         .otherwise("Unknown")
    )

    # ── 3.10 Standardise department → title case, consolidate aliases ─────
    df = df.withColumn(
        "department",
        F.when(F.lower(F.trim(F.col("department"))).isin(
                "it","information technology","information technology dept"), "IT")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "analytics","data analytics","data analytics dept"),         "Analytics")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "hr","human resources","human resources dept"),              "HR")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "finance","accounting","finance dept"),                      "Finance")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "marketing","sales","marketing dept"),                       "Marketing")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "operations","ops","operations dept"),                       "Operations")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "engineering","engineering dept"),                           "Engineering")
         .when(F.lower(F.trim(F.col("department"))).isin(
                "legal","legal dept"),                                       "Legal")
         .otherwise(F.initcap(F.trim(F.col("department"))))
    )

    metrics["output_count"] = df.count()
    log.info(f"Rows after all cleaning: {metrics['output_count']}")
    return df, metrics


# ─────────────────────────────────────────────────────────────────────────────
# 4. Transform & Enrich
# ─────────────────────────────────────────────────────────────────────────────
def transform(df: DataFrame) -> DataFrame:
    """Apply all business-logic transformations and enrichment columns."""
    today_lit = F.lit(str(TODAY)).cast(DateType())

    df = (
        df
        # ── Full name ─────────────────────────────────────────────────────
        .withColumn(
            "full_name",
            F.concat_ws(" ", F.col("first_name"), F.col("last_name"))
        )

        # ── Email domain ──────────────────────────────────────────────────
        .withColumn(
            "email_domain",
            F.split(F.col("email"), "@").getItem(1)
        )

        # ── Age from birth_date ───────────────────────────────────────────
        # floor((today - birth_date) / 365.25) → integer years
        .withColumn(
            "age",
            F.when(
                F.col("birth_date").isNotNull(),
                F.floor(F.datediff(today_lit, F.col("birth_date")) / 365.25)
                 .cast(IntegerType())
            ).otherwise(F.lit(None).cast(IntegerType()))
        )

        # ── Tenure in years ───────────────────────────────────────────────
        .withColumn(
            "tenure_years",
            F.round(
                F.datediff(today_lit, F.col("hire_date")) / 365.25,
                1
            ).cast(DecimalType(3, 1))
        )

        # ── Salary band ───────────────────────────────────────────────────
        .withColumn(
            "salary_band",
            F.when(F.col("salary") < 50_000,                      "Junior")
             .when(F.col("salary").between(50_000, 80_000),        "Mid")
             .when(F.col("salary") > 80_000,                       "Senior")
             .otherwise("Unknown")
        )

        # ── Cast manager_id (may be blank string) ─────────────────────────
        .withColumn(
            "manager_id",
            F.when(
                F.trim(F.col("manager_id")) == "",
                F.lit(None).cast(IntegerType())
            ).otherwise(F.col("manager_id").cast(IntegerType()))
        )

        # ── Truncate long text fields to schema limits ─────────────────────
        .withColumn("job_title",  F.col("job_title").substr(1, 100))
        .withColumn("department", F.col("department").substr(1, 50))
        .withColumn("city",       F.col("city").substr(1, 50))
        .withColumn("state",      F.col("state").substr(1, 2))
        .withColumn("zip_code",   F.col("zip_code").substr(1, 10))
    )

    return df


# ─────────────────────────────────────────────────────────────────────────────
# 5. Select final columns in schema order
# ─────────────────────────────────────────────────────────────────────────────
FINAL_COLS = [
    "employee_id", "first_name", "last_name", "full_name",
    "email", "email_domain",
    "hire_date", "job_title", "department",
    "salary", "salary_band",
    "manager_id",
    "address", "city", "state", "zip_code",
    "birth_date", "age", "tenure_years",
    "status",
]


# ─────────────────────────────────────────────────────────────────────────────
# 6. Load to PostgreSQL
# ─────────────────────────────────────────────────────────────────────────────
def load_to_postgres(df: DataFrame) -> int:
    """Write the clean dataframe to employees_clean. Returns row count."""
    final_df = df.select(FINAL_COLS)
    count    = final_df.count()

    log.info(f"Writing {count} rows to PostgreSQL employees_clean …")
    (
        final_df.write
        .format("jdbc")
        .option("url",    POSTGRES_URL)
        .option("dbtable", "employees_clean")
        .option("user",   POSTGRES_PROPS["user"])
        .option("password", POSTGRES_PROPS["password"])
        .option("driver",  POSTGRES_PROPS["driver"])
        .option("batchsize", 1000)
        .option("truncate", "true")
        .mode("overwrite")       # idempotent; swap to "append" for incremental
        .save()
    )
    log.info("Load complete.")
    return count


# ─────────────────────────────────────────────────────────────────────────────
# 7. Write audit row
# ─────────────────────────────────────────────────────────────────────────────
def write_audit(spark: SparkSession, metrics: dict, loaded: int):
    from pyspark.sql.types import (
        StructType, StructField, IntegerType, StringType, TimestampType
    )
    from datetime import datetime

    schema = StructType([
        StructField("run_timestamp",       TimestampType(),  True),
        StructField("total_input",         IntegerType(), True),
        StructField("duplicates_removed",  IntegerType(), True),
        StructField("invalid_emails",      IntegerType(), True),
        StructField("future_dates",        IntegerType(), True),
        StructField("null_required",       IntegerType(), True),
        StructField("total_loaded",        IntegerType(), True),
        StructField("status",              StringType(),  True),
        StructField("notes",               StringType(),  True),
    ])
    row = [(
        datetime.now(),
        metrics.get("input_count",         0),
        metrics.get("duplicates_removed",  0),
        metrics.get("invalid_emails",      0),
        metrics.get("future_dates",        0),
        metrics.get("null_required",       0),
        loaded,
        "SUCCESS",
        f"Pipeline ran on {TODAY}",
    )]
    audit_df = spark.createDataFrame(row, schema)
    (
        audit_df.write
        .format("jdbc")
        .option("url",    POSTGRES_URL)
        .option("dbtable", "pipeline_audit")
        .option("user",   POSTGRES_PROPS["user"])
        .option("password", POSTGRES_PROPS["password"])
        .option("driver",  POSTGRES_PROPS["driver"])
        .mode("append")
        .save()
    )
    log.info("Audit row written.")


# ─────────────────────────────────────────────────────────────────────────────
# 8. Entrypoint
# ─────────────────────────────────────────────────────────────────────────────
def main():
    spark = get_spark()
    log.info("═" * 60)
    log.info("Employee Data Pipeline – START")
    log.info("═" * 60)

    try:
        # Read
        raw_df = read_raw(spark, RAW_CSV_PATH)

        # Clean
        clean_df, metrics = clean(raw_df)

        # Transform + Enrich
        final_df = transform(clean_df)

        # Show a sample in logs (useful for debugging)
        log.info("Sample of transformed data:")
        final_df.select(
            "employee_id", "full_name", "email", "department",
            "salary", "salary_band", "tenure_years", "age"
        ).show(5, truncate=False)

        # Load
        loaded = load_to_postgres(final_df)

        # Audit
        write_audit(spark, metrics, loaded)

        log.info("═" * 60)
        log.info("Pipeline summary:")
        log.info(f"  Input rows       : {metrics.get('input_count', '?')}")
        log.info(f"  Duplicates rm    : {metrics.get('duplicates_removed', '?')}")
        log.info(f"  Invalid emails   : {metrics.get('invalid_emails', '?')}")
        log.info(f"  Future dates rm  : {metrics.get('future_dates', '?')}")
        log.info(f"  Null-required rm : {metrics.get('null_required', '?')}")
        log.info(f"  Loaded           : {loaded}")
        log.info("Pipeline – SUCCESS")
        log.info("═" * 60)

    except Exception as exc:
        log.exception(f"Pipeline FAILED: {exc}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
