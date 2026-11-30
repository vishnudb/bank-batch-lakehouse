"""Generate daily customer and account snapshots with changes, for the SCD Type 2 exercise.

Reads the day 1 files you already have:
    <BASE>/customers/customers.csv
    <BASE>/accounts/accounts.csv
Writes full snapshots (every row, every day) to:
    <BASE>/scd/customers/snapshot_date=YYYY-MM-DD/customers.csv
    <BASE>/scd/accounts/snapshot_date=YYYY-MM-DD/accounts.csv

In Databricks set BASE to /Volumes/<catalog>/<schema>/bank/landing
"""
import csv, os, random

BASE = "bank_data"   # change for Databricks, e.g. /Volumes/<catalog>/<schema>/bank/landing
random.seed(11)

CITIES = ["Chennai", "Coimbatore", "Mumbai", "Delhi", "Pune", "Bengaluru", "Hyderabad"]
SEGMENTS = ["Retail", "Premium", "Corporate"]
BRANCHES = ["Chennai", "Coimbatore", "Mumbai", "Delhi", "Pune"]
FIRST = ["Arun", "Priya", "Karthik", "Divya", "Rahul", "Meena", "Suresh", "Anita", "Vijay", "Kavya"]
LAST = ["Kumar", "Sharma", "Iyer", "Reddy", "Nair", "Patel", "Singh", "Das", "Rao", "Menon"]


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def write(path, rows, header):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=header)
        w.writeheader()
        w.writerows(rows)


def other(options, current):
    return random.choice([o for o in options if o != current])


def next_customers(rows, city_changes, segment_changes, new_ids, repeat_ids=()):
    rows = [dict(r) for r in rows]
    by_id = {int(r["customer_id"]): r for r in rows}
    pool = [i for i in by_id if i not in repeat_ids]
    picked = list(repeat_ids) + random.sample(pool, city_changes + segment_changes - len(repeat_ids))
    for i in picked[:city_changes]:
        by_id[i]["city"] = other(CITIES, by_id[i]["city"])
    for i in picked[city_changes:]:
        by_id[i]["segment"] = other(SEGMENTS, by_id[i]["segment"])
    for i in new_ids:
        rows.append({"customer_id": str(i), "name": f"{random.choice(FIRST)} {random.choice(LAST)}",
                     "city": random.choice(CITIES), "segment": random.choice(SEGMENTS)})
    return rows, set(picked)


def next_accounts(rows, branch_changes, new_ids, max_customer, repeat_ids=()):
    rows = [dict(r) for r in rows]
    by_id = {int(r["account_id"]): r for r in rows}
    pool = [i for i in by_id if i not in repeat_ids]
    picked = list(repeat_ids) + random.sample(pool, branch_changes - len(repeat_ids))
    for i in picked:
        by_id[i]["branch"] = other(BRANCHES, by_id[i]["branch"])
    for i in new_ids:
        rows.append({"account_id": str(i), "customer_id": str(random.randint(1, max_customer)),
                     "branch": random.choice(BRANCHES), "account_type": random.choice(["SAVINGS", "CURRENT"])})
    return rows, set(picked)


cust_h = ["customer_id", "name", "city", "segment"]
acct_h = ["account_id", "customer_id", "branch", "account_type"]

c1 = read(f"{BASE}/customers/customers.csv")
a1 = read(f"{BASE}/accounts/accounts.csv")

# day 2: 15 customers change (10 city, 5 segment), 5 new customers; 12 accounts change branch, 6 new accounts
c2, c2_changed = next_customers(c1, 10, 5, range(201, 206))
a2, a2_changed = next_accounts(a1, 12, range(2001, 2007), 205)
# day 3: 11 customers change (8 city, 3 segment; 3 of them changed on day 2 too), 3 new; 8 accounts change (2 repeat), 4 new
c3, _ = next_customers(c2, 8, 3, range(206, 209), repeat_ids=sorted(c2_changed)[:3])
a3, _ = next_accounts(a2, 8, range(2007, 2011), 208, repeat_ids=sorted(a2_changed)[:2])

for day, c, a in [("2026-11-24", c1, a1), ("2026-11-25", c2, a2), ("2026-11-26", c3, a3)]:
    write(f"{BASE}/scd/customers/snapshot_date={day}/customers.csv", c, cust_h)
    write(f"{BASE}/scd/accounts/snapshot_date={day}/accounts.csv", a, acct_h)
    print(day, "customers:", len(c), "accounts:", len(a))
