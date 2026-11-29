
import json
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]

PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
REJECTED_DIR = PROJECT_ROOT / "data" / "rejected"

# Locate latest output files
processed_files = sorted(
    PROCESSED_DIR.glob("payments_processed_*.csv"),
    key=lambda p: p.stat().st_mtime
)

report_files = sorted(
    PROCESSED_DIR.glob("payments_report_*.json"),
    key=lambda p: p.stat().st_mtime
)

rejected_files = sorted(
    REJECTED_DIR.glob("payments_rejected_*.csv"),
    key=lambda p: p.stat().st_mtime
)

assert processed_files
assert report_files
assert rejected_files

processed_df = pd.read_csv(processed_files[-1])
rejected_df = pd.read_csv(rejected_files[-1])

with open(report_files[-1], "r", encoding="utf-8") as file:
    report = json.load(file)

# Verify counts
assert len(processed_df) == 103884
assert len(rejected_df) == 2

assert report["input_rows"] == 103886
assert report["valid_rows"] == 103884
assert report["total_rejected_rows"] == 2

# Verify rejected records
assert "rejection_reason" in rejected_df.columns

assert (
    rejected_df["rejection_reason"]
    .str.contains("payment_installments")
    .all()
)

assert (rejected_df["payment_installments"] == 0).all()

print("PAYMENTS OUTPUT VERIFICATION")
print("=============================")
print("Processed records:", len(processed_df))
print("Rejected records:", len(rejected_df))
print("Report status:", report["status"])

print("\nRejection reasons:")
print(rejected_df["rejection_reason"].value_counts())

print("\nAll payments output verification tests passed!")
