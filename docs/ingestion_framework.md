
# Week 2 – Python Ingestion Framework

## 1. Overview

Developed a reusable Python-based ingestion framework for processing the Olist Brazilian E-Commerce dataset.

The framework supports CSV, JSON, and NDJSON ingestion, data cleaning, type conversion, data quality validation, exception handling, logging, and rejected-record management.

## 2. Technology Stack

- Python 3.12
- Pandas
- NumPy
- python-dateutil
- Pytest
- PostgreSQL (previous project stage)

## 3. Framework Architecture

```text
Source Files (CSV / JSON / NDJSON)
              |
              v
       Ingestion Readers
              |
              v
       Ingestion Manager
              |
              v
        Data Cleaning
              |
              v
       Type Conversion
              |
              v
      Dataset Validators
              |
       +------+------+
       |             |
       v             v
   Valid Data    Rejected Data
       |             |
       v             v
 data/processed  data/rejected
       |
       v
 Execution Reports
```

## 4. Implemented Features

### File Ingestion
- CSV reader using Pandas.
- JSON reader.
- NDJSON reader.
- Unified ingestion manager.
- File existence, extension, and empty-file checks.

### Data Processing
- Column-name standardization.
- Whitespace removal.
- Blank-value normalization.
- Exact duplicate detection.
- Data type conversion for strings, integers, floats, and timestamps.

### Data Quality Validation
- Required-field validation.
- Null-value checks.
- Unique-key validation.
- Numeric range validation.
- Foreign-key validation.
- Timestamp chronology checks.
- Dataset-specific business rules.

### Error Handling
- Custom exception classes.
- Centralized logging.
- Rejected-record CSV generation.
- Row-level rejection reasons.
- Timestamped execution reports.

## 5. Dataset Pipeline Results

| Dataset | Input Rows | Valid Rows | Rejected / Duplicate Rows |
|---|---:|---:|---:|
| Customers | 99,441 | 99,441 | 0 |
| Orders | 99,441 | 98,059 | 1,382 |
| Order Items | 112,650 | 112,650 | 0 |
| Payments | 103,886 | 103,884 | 2 |
| Products | 32,951 | 32,951 | 0 |
| Sellers | 3,095 | 3,095 | 0 |
| Reviews | 99,224 | 99,224 | 0 |
| Geolocation | 1,000,163 | 738,332 | 261,831 |
| Category Translation | 71 | 71 | 0 |

Note:
- Orders contain 1,382 timestamp chronology anomalies.
- Payments contain two records with invalid installment values.
- Geolocation contains 261,831 exact duplicate rows, stored separately.
- Products contain 623 category records flagged for review (610 missing and 13 unmatched).
- Reviews contain 1,603 records with repeated review IDs, flagged for investigation rather than automatically rejected.

## 6. Automated Testing

Executed the complete test suite:

```powershell
python -m pytest tests -v
```

Result:

- Total tests: 25
- Passed: 25
- Failed: 0
- Execution time: 51.27 seconds

Additional verification:
- All nine dataset pipelines executed successfully.
- All nine output reports passed row-count reconciliation.
- Six error-handling scenarios passed.

## 7. Project Commands

Run individual pipelines:

```powershell
python -m ingestion.run_customers_pipeline
python -m ingestion.run_orders_pipeline
python -m ingestion.run_payments_pipeline
```

Run all dataset pipelines:

```powershell
python -m ingestion.run_all_pipelines
```

Verify outputs:

```powershell
python -m tests.test_master_ingestion_outputs
```

Run all automated tests:

```powershell
python -m pytest tests -v
```

## 8. Output Directories

- `data/raw/` – Original source datasets.
- `data/processed/` – Validated and processed datasets and reports.
- `data/rejected/` – Duplicate and rejected records.
- `logs/` – Ingestion execution logs.
- `tests/` – Automated test cases.
- `config/` – Dataset schemas and validation configurations.
- `ingestion/` – Reusable ingestion framework.

## 9. Future Improvements

- Integrate AWS S3 as the Bronze storage layer.
- Implement PySpark transformations.
- Introduce Apache Kafka or Amazon Kinesis for streaming ingestion.
- Orchestrate workflows using Apache Airflow.
- Add automated cloud monitoring and alerting.
