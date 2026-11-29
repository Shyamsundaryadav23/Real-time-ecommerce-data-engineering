
# Olist E-Commerce Dataset — Data Quality Findings

## 1. Dataset Overview

Nine raw CSV datasets were imported into PostgreSQL under the `raw` schema.

| Table | Rows |
|---|---:|
| `customers` | 99,441 |
| `orders` | 99,441 |
| `order_items` | 112,650 |
| `payments` | 103,886 |
| `products` | 32,951 |
| `sellers` | 3,095 |
| `reviews` | 99,224 |
| `geolocation` | 1,000,163 |
| `category_translation` | 71 |

All source columns were initially stored as `TEXT` to preserve the original data.

## 2. Missing Key Values

No missing candidate key values were found in the eight checked tables.

## 3. Duplicate Key Findings

| Table | Duplicate key groups |
|---|---:|
| `customers` | 0 |
| `orders` | 0 |
| `order_items` (composite key) | 0 |
| `payments` (composite key) | 0 |
| `products` | 0 |
| `sellers` | 0 |
| `reviews` (`review_id`) | 789 |
| `category_translation` | 0 |

Review IDs are not unique in the imported dataset. Exact duplicate complete rows were not found.

**Action:** Preserve all review records and investigate repeated review IDs in Silver.

## 4. Foreign-Key Integrity

| Relationship | Unmatched rows |
|---|---:|
| `orders` → `customers` | 0 |
| `order_items` → `orders` | 0 |
| `order_items` → `products` | 0 |
| `order_items` → `sellers` | 0 |
| `payments` → `orders` | 0 |
| `reviews` → `orders` | 0 |
| `products` → `category_translation` | 13 |

The 13 unmatched product categories are:

- `portateis_cozinha_e_preparadores_de_alimentos`: 10
- `pc_gamer`: 3

Additionally, 610 products have missing category values.

**Action:** Preserve original category values and flag unmatched or missing translations.

## 5. Numeric Validation

### Format validation

All 11 checked numeric columns passed format validation.

### Business-range validation

| Column | Invalid records |
|---|---:|
| `payment_installments` (< 1) | 2 |
| `product_weight_g` (≤ 0) | 4 |
| Other checked numeric columns | 0 |

The two payment records have zero installments. Four products have zero weight.

**Action:** Preserve source values and flag these records for review.

## 6. Timestamp Validation

All eight checked timestamp columns passed format validation.

### Chronology validation

| Rule | Invalid records |
|---|---:|
| Approval before purchase | 0 |
| Carrier delivery before approval | 1,359 |
| Customer delivery before carrier delivery | 23 |
| Review answer before review creation | 0 |

### Carrier-before-approval investigation

| Order status | Violations |
|---|---:|
| Delivered | 1,350 |
| Shipped | 9 |
| **Total** | **1,359** |

Average timestamp difference:

- Delivered: 1.03 days
- Shipped: 1.34 days

Maximum difference:

- Delivered: 171.22 days
- Shipped: 4.10 days

The largest anomaly has a carrier timestamp of 26 January 2018 and approval timestamp of 16 July 2018.

### Customer-before-carrier investigation

There are 23 identified records. All have delivered status. The affected records have `order_delivered_customer_date` earlier than `order_delivered_carrier_date`.

**Action:** Classify chronology anomalies as `TIMESTAMP_SEQUENCE_VIOLATION` or `CARRIER_BEFORE_APPROVAL` and preserve the original timestamps.

## 7. Raw Data Preservation Policy

- No source records were deleted.
- No original source values were overwritten.
- No source timestamps were corrected.
- Data-quality issues will be flagged and handled in the Silver layer.
- Raw tables remain the source-preservation layer.
- Maintain traceability to source records.

## 8. Conclusion

The raw Olist datasets have been successfully imported and profiled. Primary candidate keys, foreign-key relationships, numeric formats, timestamp formats, and business-range rules were evaluated.

Several data-quality issues were identified, including repeated review IDs, unmatched product categories, invalid numeric business values, and timestamp chronology violations.

These findings will guide the development of the Silver transformation layer in the next project phase.

## 9. Gold Warehouse Referential Integrity Reconciliation

During Athena validation of the Gold warehouse, orphan records were identified between the order facts and their associated order items and payments.

### 9.1 Rejected orders

The ingestion framework rejected 1,382 unique orders because of timestamp chronology violations.

| Rejection reason | Records |
|---|---:|
| Carrier delivery earlier than approval | 1,359 |
| Customer delivery earlier than carrier delivery | 23 |
| **Total rejected orders** | **1,382** |

All 1,382 rejected order IDs were unique.

### 9.2 Orphan order-item records

Athena identified 1,601 order-item records referencing orders absent from `fact_orders`.

Local reconciliation confirmed:

- 1,601 order-item rows belong to rejected orders.
- All 1,382 rejected order IDs were found in the processed order-item dataset.
- No rejected order ID was missing from the order-item reconciliation.

### 9.3 Orphan payment records

Athena identified 1,432 payment records referencing orders absent from `fact_orders`.

Local reconciliation confirmed:

- 1,432 payment rows belong to 1,381 rejected orders.
- One rejected order had no processed payment record.

Further investigation identified that order:

`744bade1fcf9ff3f31d860ace076d422`

Its payment was rejected because `payment_installments = 0`, violating the minimum installment validation rule.

The same payment appeared in two rejection files generated by separate ingestion runs. These are repeated rejection records for the same underlying payment, not two distinct payments.

### 9.4 Reconciliation summary

| Finding | Records |
|---|---:|
| Rejected orders | 1,382 |
| Orphan order-item rows in Gold | 1,601 |
| Orphan payment rows in Gold | 1,432 |
| Distinct rejected orders represented in order items | 1,382 |
| Distinct rejected orders represented in payments | 1,381 |
| Rejected orders without a processed payment | 1 |

Product and seller references in `fact_order_items` were separately validated and had zero orphan records.

### 9.5 Data treatment decision

- Preserve all original records in the raw layer.
- Retain rejected records and their rejection reasons for auditability.
- Do not fabricate missing order or payment records.
- Do not silently delete valid order-item or payment records.
- Document that Gold order-to-item and order-to-payment relationships are not fully referentially complete because upstream records were rejected.
- Consider a separate rejected-orders or data-quality reporting dataset in a future iteration.

### 9.6 Conclusion

The Gold orphan records were successfully reconciled against the ingestion rejection outputs.

The 1,601 orphan order-item rows and 1,432 orphan payment rows are explained by rejected orders. The one order without a processed payment also has an independently rejected payment record due to zero installments.

These findings are documented as expected data-quality exclusions rather than unexplained warehouse corruption.
