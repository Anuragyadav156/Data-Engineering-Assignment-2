"""
generate_data.py
────────────────
Generates employees_raw.csv with 1 100 records that intentionally contain
the data-quality problems the Spark job must handle:
  • Missing / null values
  • Duplicate employee_ids
  • Invalid email formats
  • Future hire_dates
  • Salary strings with currency symbols and commas
  • Mixed-case names and departments
  • Inconsistent status values
"""

import csv
import random
import string
from datetime import date, timedelta

try:
    from faker import Faker
    fake = Faker("en_US")
    USE_FAKER = True
except ImportError:
    USE_FAKER = False
    print("Faker not installed – using built-in fallback data.")

# ── Seed for reproducibility ─────────────────────────────────────────────────
random.seed(42)
if USE_FAKER:
    Faker.seed(42)

# ── Reference data ────────────────────────────────────────────────────────────
DEPARTMENTS = [
    "IT", "it", "Information Technology",           # duplicates of same dept
    "Analytics", "ANALYTICS", "Data Analytics",
    "HR", "Human Resources", "hr",
    "Finance", "FINANCE", "Accounting",
    "Marketing", "MARKETING", "Sales",
    "Operations", "Ops", "OPERATIONS",
    "Engineering", "Engineering Dept",
    "Legal", "LEGAL",
]

JOB_TITLES = [
    "Software Engineer", "Senior Software Engineer", "Data Analyst",
    "Data Engineer", "Data Scientist", "Manager", "Senior Manager",
    "HR Specialist", "HR Manager", "Finance Analyst", "Marketing Manager",
    "DevOps Engineer", "Cloud Architect", "Product Manager",
    "Business Analyst", "QA Engineer", "UX Designer",
    "Sales Representative", "Account Executive", "Legal Counsel",
]

STATUSES = ["Active", "ACTIVE", "active", "Inactive", "INACTIVE",
            "Terminated", "terminated", "On Leave", "on leave"]

US_STATES = ["NY", "CA", "IL", "TX", "FL", "WA", "MA", "GA", "NC", "OH",
             "PA", "MI", "AZ", "CO", "MN"]

FIRST_NAMES = ["john", "JANE", "Bob", "ALICE", "charlie", "Diana",
               "Eve", "FRANK", "grace", "Henry", "Irene", "JACK",
               "Karen", "Liam", "MARY", "noah", "Olivia", "PETER",
               "Quinn", "rachel", "SAMUEL", "tina", "Uma", "VICTOR",
               "wendy", "XAVIER", "yasmin", "ZOE"]

LAST_NAMES  = ["DOE", "smith", "Johnson", "WILLIAMS", "brown", "Jones",
               "GARCIA", "miller", "Davis", "WILSON", "moore", "Taylor",
               "ANDERSON", "thomas", "Jackson", "WHITE", "harris",
               "MARTIN", "thompson", "GARCIA", "martinez", "ROBINSON",
               "clark", "RODRIGUEZ", "lewis", "LEE", "walker", "HALL"]

# ── Helpers ───────────────────────────────────────────────────────────────────
TODAY = date.today()


def rand_date(start_year: int, end_year: int) -> date:
    start = date(start_year, 1, 1)
    end   = date(end_year, 12, 31)
    return start + timedelta(days=random.randint(0, (end - start).days))


def format_salary(amount: float, style: int) -> str:
    """Return salary in one of several dirty formats."""
    if style == 0:
        return str(int(amount))                          # plain integer
    if style == 1:
        return f"${amount:,.0f}"                         # $75,000
    if style == 2:
        return f"$ {amount:,.0f}"                        # $ 75,000 (space)
    if style == 3:
        return f"USD {amount:.2f}"                       # USD 75000.00
    if style == 4:
        return f"{amount:,.2f}"                          # 75,000.00
    return str(int(amount))


def make_email(first: str, last: str, style: int) -> str:
    """Return email in one of several formats, some invalid."""
    domains   = ["company.com", "COMPANY.COM", "corp.org", "business.net",
                 "example.io"]
    bad_email = ["notanemail", "missing@domain", "@nodomain.com",
                 "no-at-sign.com", "double@@company.com", ""]
    f = first.lower().strip()
    l = last.lower().strip()
    d = random.choice(domains)
    if style == 0: return f"{f}.{l}@{d}"
    if style == 1: return f"{f[0]}{l}@{d}"
    if style == 2: return f"{f}_{l}@{d}".upper()
    if style == 3: return f"{f}@{d.upper()}"
    if style == 4: return f"{f}.{l}@company"   # missing TLD – invalid
    if style == 5: return random.choice(bad_email)
    return f"{f}.{l}@{d}"


def make_address(style: int) -> tuple:
    """Return (address, city, state, zip)."""
    cities  = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix",
               "Philadelphia", "San Antonio", "San Diego", "Dallas", "Austin"]
    city    = random.choice(cities) if USE_FAKER else random.choice(cities)
    state   = random.choice(US_STATES)
    zipcode = f"{random.randint(10000, 99999)}"
    if style < 3 and USE_FAKER:
        return fake.street_address(), city, state, zipcode
    if style == 3:
        return "", city, state, zipcode       # missing address
    if style == 4:
        return f"{random.randint(1,999)} Main St", "", state, zipcode  # missing city
    return f"{random.randint(1,999)} Oak Ave", city, state, zipcode


# ── Build base records ────────────────────────────────────────────────────────
def generate_record(emp_id: int, manager_pool: list) -> dict:
    first = random.choice(FIRST_NAMES)
    last  = random.choice(LAST_NAMES)

    # birth_date: 22–65 years old
    birth_date = rand_date(TODAY.year - 65, TODAY.year - 22)

    # hire_date: mostly past, ~3% future (data error)
    if random.random() < 0.03:
        hire_date = rand_date(TODAY.year + 1, TODAY.year + 3)   # future – invalid
    else:
        hire_date = rand_date(2000, TODAY.year)

    salary_base = random.uniform(35_000, 130_000)
    salary_str  = format_salary(salary_base, random.randint(0, 5))

    email_style = random.choices(
        [0, 1, 2, 3, 4, 5],
        weights=[40, 20, 15, 10, 10, 5]
    )[0]
    email = make_email(first, last, email_style)

    addr_style = random.randint(0, 4)
    address, city, state, zipcode = make_address(addr_style)

    manager_id = random.choice(manager_pool) if random.random() > 0.1 else ""

    # Randomly null out non-critical fields
    if random.random() < 0.05: address  = ""
    if random.random() < 0.04: city     = ""
    if random.random() < 0.03: zip_code = ""
    else:                       zip_code = zipcode

    return {
        "employee_id": emp_id,
        "first_name":  first,
        "last_name":   last,
        "email":       email,
        "hire_date":   hire_date.isoformat(),
        "job_title":   random.choice(JOB_TITLES),
        "department":  random.choice(DEPARTMENTS),
        "salary":      salary_str,
        "manager_id":  manager_id,
        "address":     address,
        "city":        city,
        "state":       state,
        "zip_code":    zip_code,
        "birth_date":  birth_date.isoformat(),
        "status":      random.choice(STATUSES),
    }


def generate_csv(output_path: str = "data/employees_raw.csv", n: int = 1000):
    COLS = [
        "employee_id","first_name","last_name","email","hire_date",
        "job_title","department","salary","manager_id","address",
        "city","state","zip_code","birth_date","status"
    ]

    manager_pool = list(range(1001, 1050))   # subset act as managers
    records      = []

    # 1 000 unique base records
    for i in range(n):
        emp_id = 1001 + i
        records.append(generate_record(emp_id, manager_pool))

    # Inject ~50 duplicates (same employee_id, slightly varied data)
    dup_ids = random.sample(range(1001, 1001 + n), 50)
    for did in dup_ids:
        orig = next(r for r in records if r["employee_id"] == did)
        dup  = orig.copy()
        # Vary a field slightly to make it a realistic duplicate
        dup["email"] = dup["email"].upper()
        records.append(dup)

    # Inject 30 rows with null/empty employee_id (completely broken rows)
    for _ in range(30):
        bad = generate_record(random.randint(5000, 9999), manager_pool)
        bad["employee_id"] = ""
        records.append(bad)

    random.shuffle(records)

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLS)
        writer.writeheader()
        writer.writerows(records)

    print(f"Successfully generated {len(records)} rows ({output_path})")
    print(f"  Base records : {n}")
    print(f"  Duplicates   : {len(dup_ids)}")
    print(f"  Null-id rows : 30")


if __name__ == "__main__":
    import os, sys
    out = sys.argv[1] if len(sys.argv) > 1 else "data/employees_raw.csv"
    os.makedirs(os.path.dirname(out) if os.path.dirname(out) else ".", exist_ok=True)
    generate_csv(out)
