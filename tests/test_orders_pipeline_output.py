
import json
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]

PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
REJECTED_DIR = PROJECT_ROOT / "data" / "rejected"

# Find the latest orders output files
processed_files = sorted(
    PROCESSED_DIR.glob("orders_processed_*.csv"),
    key=lambda path: path.stat().st_mtime
)

report_files = sorted(
    PROCESSED_DIR.glob("orders_report_*.json"),
    key=lambda path: path.stat().st_mtime
)

rejected_files = sorted(
    REJECTED_DIR.glob("orders_rejected_*.csv"),
    key=lambda path: path.stat().st_mtime
)

assert processed_files, "Processed file not found"
assert report_files, "Execution report not found"
assert rejected_files, "Rejected file not found"

processed_file = processed_files[-1]
report_file = report_files[-1]
rejected_file = rejected_files[-1]

# Read generated outputs
processed_df = pd.read_csv(processed_file)
rejected_df = pd.read_csv(rejected_file)

with open(report_file, "r", encoding="utf-8") as file:
    report = json.load(file)

# Verify record counts
assert len(processed_df) == 98059
assert len(rejected_df) == 1382
assert report["input_rows"] == 99441
assert report["valid_rows"] == 98059
assert report["total_rejected_rows"] == 1382

# Verify rejection reasons
assert "rejection_reason" in rejected_df.columns
assert rejected_df["rejection_reason"].notna().all()

print("ORDERS OUTPUT VERIFICATION")
print("===========================")
print("Processed records:", len(processed_df))
print("Rejected records:", len(rejected_df))
print("Report status:", report["status"])
print("Rejection reasons:")
print(rejected_df["rejection_reason"].value_counts())
print("\nAll output verification tests passed!")
