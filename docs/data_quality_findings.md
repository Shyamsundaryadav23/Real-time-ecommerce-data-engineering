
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
