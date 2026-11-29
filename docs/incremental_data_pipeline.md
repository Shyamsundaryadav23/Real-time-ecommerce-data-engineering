# Incremental Data Engineering Pipeline

## 1. Overview

This module implements a batch-based incremental data engineering pipeline for the Olist e-commerce dataset using Python, PySpark, Amazon S3, and a JSON ingestion manifest.

The historical Olist dataset is divided into four chronological batches to simulate incremental data arrivals. Each batch is processed independently through Bronze, Silver, and Gold layers.

**Important:** These are simulated historical batches, not live streaming events.

## 2. Architecture

```text
Historical Olist Dataset
          |
          v
  Incremental Batch Generator
          |
          v
     BRONZE LAYER
  Python CSV ingestion
  SHA-256 checksums
  Batch IDs and watermarks
          |
          v
     Amazon S3 Bronze
          |
          v
   Incremental Silver
  PySpark transformations
  Schema enforcement
  Data quality handling
  Parquet + Snappy
          |
          v
     Amazon S3 Silver
          |
          v
    Incremental Gold
  Fact table generation
  Dimension lookups
  Referential integrity checks
  Schema and key validation
          |
          v
     Amazon S3 Gold
          |
          v
    Query-ready Parquet
```

## 3. Incremental batch generation

Four chronological batches were generated using processed Olist records.

| Dataset | Total records across batches |
|---|---:|
| Orders | 98,059 |
| Order items | 111,049 |
| Payments | 102,452 |
| Reviews | 97,848 |

Child records are associated with their corresponding order batch using `order_id`.

The differences between these totals and the full Silver historical datasets are due to records associated with excluded orders identified during data quality validation.

## 4. Bronze layer

Responsibilities:

- Read generated incremental CSV batches.
- Calculate SHA-256 checksums.
- Generate unique batch execution IDs.
- Upload batch files to Amazon S3.
- Record batch processing status.
- Track the maximum order purchase timestamp as a watermark.
- Skip unchanged batches and protect previously successful batch inputs.

S3 location:

`s3://olist-ecommerce-data-lake-2026/bronze/incremental/`

Four batches, each containing four datasets, were successfully uploaded and verified.

## 5. Silver layer

Responsibilities:

- Download incremental Bronze files from S3.
- Read records using explicit PySpark schemas.
- Apply existing Silver transformation and metadata logic.
- Write Parquet files with Snappy compression.
- Publish each batch from a staging directory.
- Track local Silver processing status.
- Upload Silver Parquet outputs to S3.

S3 location:

`s3://olist-ecommerce-data-lake-2026/silver/incremental/`

Four batches were successfully processed and published.

| Dataset | Total Silver rows |
|---|---:|
| Orders | 98,059 |
| Order items | 111,049 |
| Payments | 102,452 |
| Reviews | 97,848 |
| **Total** | **409,408** |

## 6. Gold layer

Three incremental fact tables are generated for each batch:

### fact_orders
Contains order-level information, customer references, order dates, status, delivery timestamps, and delivery metrics.

### fact_order_items
Contains order item details, product and seller references, prices, freight values, and calculated item amounts.

### fact_payments
Contains payment sequence, payment type, installment information, and payment value.

Existing historical Gold dimensions are reused for referential integrity validation.

Validation includes:

- Required key checks.
- Duplicate business-key checks.
- Foreign-key checks against customer, date, product, and seller dimensions.
- Fact-to-fact relationship checks.
- Schema consistency against existing Gold schemas.

Incremental outputs are stored separately from historical Gold outputs.

Local location:

`data/gold/incremental/`

S3 location:

`s3://olist-ecommerce-data-lake-2026/gold/incremental/`

## 7. Gold reconciliation results

All four batches were successfully reconciled.

| Gold table | Expected total | Actual total | Result |
|---|---:|---:|---|
| fact_orders | 98,059 | 98,059 | PASS |
| fact_order_items | 111,049 | 111,049 | PASS |
| fact_payments | 102,452 | 102,452 | PASS |

No duplicate business-key groups were found across the combined incremental outputs.

All four batches had matching schemas for each fact table.

## 8. S3 publication results

| Layer | Batches | Publication result |
|---|---:|---|
| Bronze | 4 | SUCCESS |
| Silver | 4 | SUCCESS |
| Gold | 4 | SUCCESS |

Gold publication produced:

- 4 successful batches.
- 3 fact tables per batch.
- 12 verified Parquet objects.
- 0 upload failures.

Each Gold upload was verified using S3 `head_object` and local-versus-remote file-size comparison.

## 9. Manifest tracking

The ingestion manifest is maintained at:

`ingestion/metadata/ingestion_manifest.json`

Each incremental batch tracks:

- Bronze processing status.
- Silver processing status.
- Silver S3 publication status.
- Gold S3 publication status.
- Batch execution IDs.
- Checksums.
- Uploaded file details.
- Start and completion timestamps.
- Errors, when applicable.

Final manifest verification:

| Batch | Bronze | Silver | Silver S3 | Gold S3 | Gold files |
|---|---|---|---|---|---:|
| batch_01 | SUCCESS | SUCCESS | SUCCESS | SUCCESS | 3 |
| batch_02 | SUCCESS | SUCCESS | SUCCESS | SUCCESS | 3 |
| batch_03 | SUCCESS | SUCCESS | SUCCESS | SUCCESS | 3 |
| batch_04 | SUCCESS | SUCCESS | SUCCESS | SUCCESS | 3 |

## 10. Important implementation considerations

- Historical Gold datasets are not overwritten by incremental processing.
- Batch outputs are published through staging directories before final publication.
- SHA-256 checksums help detect changes in previously processed inputs and outputs.
- Watermarks are maintained for incremental Bronze order processing.
- The current incremental Gold outputs are batch-specific datasets, not a merged historical Gold table.
- Review duplicate detection in incremental Silver is performed within each batch; cross-batch review-ID reconciliation is a separate improvement.
- The pipeline uses simulated chronological batches and does not yet represent a continuously running Kafka or Kinesis streaming system.
- Successful S3 uploads and checksum tracking do not, by themselves, guarantee exactly-once processing.

## 11. Final outcome

The incremental batch-processing milestone is complete.

The project now demonstrates batch generation, manifest-based tracking, checksum validation, watermark management, PySpark transformations, dimensional fact generation, data