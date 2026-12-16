#!/usr/bin/env python3
"""Generate 8 invalid CSV fixtures in tests/data/ for contract-gate negative testing."""

import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
SAMPLE_CSV = BASE_DIR / "data" / "customer_care_emails.csv"
TEST_DATA_DIR = BASE_DIR / "tests" / "data"


def make_bad_csvs() -> None:
    TEST_DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not SAMPLE_CSV.exists():
        raise FileNotFoundError(f"Source CSV not found at {SAMPLE_CSV}")

    with open(SAMPLE_CSV, "r", encoding="utf-8", newline="") as f:
        reader = list(csv.reader(f))

    header = reader[0]
    rows = reader[1:]
    print(f"Loaded {len(rows)} rows and {len(header)} columns from {SAMPLE_CSV.name}")

    # 1. Renamed header: subject -> subject_x
    bad_header = [c if c != "subject" else "subject_x" for c in header]
    with open(TEST_DATA_DIR / "bad_header_renamed.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(bad_header)
        w.writerows(rows)

    # 2. Missing column: remove thread_id
    col_idx = header.index("thread_id")
    with open(TEST_DATA_DIR / "bad_missing_column.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow([c for i, c in enumerate(header) if i != col_idx])
        for r in rows:
            w.writerow([val for i, val in enumerate(r) if i != col_idx])

    # 3. Non-numeric customer_satisfaction
    cs_idx = header.index("customer_satisfaction")
    rows_cs = [list(r) for r in rows]
    rows_cs[5][cs_idx] = "not_a_number"
    with open(TEST_DATA_DIR / "bad_customer_satisfaction.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows_cs)

    # 4. Empty value in non-nullable column: sender
    sender_idx = header.index("sender")
    rows_empty = [list(r) for r in rows]
    rows_empty[10][sender_idx] = "   "
    with open(TEST_DATA_DIR / "bad_empty_non_nullable.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows_empty)

    # 5. Invalid email_status
    status_idx = header.index("email_status")
    rows_status = [list(r) for r in rows]
    rows_status[15][status_idx] = "pending"
    with open(TEST_DATA_DIR / "bad_invalid_status.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows_status)

    # 6. Invalid timestamp
    ts_idx = header.index("timestamp")
    rows_ts = [list(r) for r in rows]
    rows_ts[20][ts_idx] = "invalid_timestamp_2023"
    with open(TEST_DATA_DIR / "bad_invalid_timestamp.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows_ts)

    # 7. Malformed Python-style list in email_types
    types_idx = header.index("email_types")
    rows_malformed = [list(r) for r in rows]
    rows_malformed[25][types_idx] = "['inquiry'"
    with open(TEST_DATA_DIR / "bad_malformed_list.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows_malformed)

    # 8. Duplicate email_key case: duplicate row 0 at end
    rows_dup = [list(r) for r in rows]
    rows_dup.append(list(rows[0]))
    with open(TEST_DATA_DIR / "bad_duplicate_key.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows_dup)

    print(f"Generated 8 negative test CSV fixtures in {TEST_DATA_DIR}")


if __name__ == "__main__":
    make_bad_csvs()
