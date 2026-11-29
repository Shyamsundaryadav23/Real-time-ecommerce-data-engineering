# Incremental Gold Athena Integration

## Overview

Registered the four incremental Gold batches in the
`olist_ecommerce_warehouse` Athena database.

Each batch contains three external Parquet tables:
- fact_orders
- fact_order_items
- fact_payments

Total: 12 batch-specific external tables.

## Unified Views

Created three Athena views using UNION ALL:

- fact_orders_incremental
- fact_order_items_incremental
- fact_payments_incremental

The views combine the four batches without copying or modifying
the underlying S3 Parquet files.

## S3 Location

s3://olist-ecommerce-data-lake-2026/gold/incremental/

## Validation Results

| Dataset | Total rows | Distinct business keys |
|---|---:|---:|
| Orders | 98,059 | 98,059 |
| Order items | 111,049 | 111,049 |
| Payments | 102,452 | 102,452 |
| Total | 311,560 | 311,560 |

All row counts match the expected incremental Gold output.
No duplicate business-key groups were found.

## Architecture

S3 Incremental Gold Parquet
    -> Athena external tables (12)
    -> Unified Athena views (3)
    -> SQL analytics

## Important Note

The four batches represent simulated incremental arrivals
from the historical Olist dataset. They are not live event
streaming. Actual streaming will be implemented separately.
