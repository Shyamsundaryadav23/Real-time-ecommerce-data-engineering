# Olist E-Commerce Dataset — Data Dictionary

## 1. Project Overview

This document describes the nine raw tables used in the Real-Time E-Commerce Data Engineering Platform. The tables are stored in PostgreSQL under the `raw` schema. Source columns are stored as `TEXT` during ingestion; data type conversion and cleaning are handled in subsequent processing stages.

## 2. Database Information

- **Database:** `ecommerce_db`
- **Schema:** `raw`
- **Source:** Olist Brazilian E-Commerce Dataset
- **Number of tables:** 9

## 3. Scope and conventions

This dictionary describes the nine CSV files in `data/raw` and their corresponding tables in the PostgreSQL `raw` schema. The CSV files do not declare database types; their fields are read as text. The current table definitions also load every column as PostgreSQL `TEXT`. The expected types below are recommendations for a typed staging or analytics layer, not types currently enforced by the raw tables.

Missing-value counts below were measured from blank or whitespace-only CSV fields. Counts are per column and are based on the files in `data/raw`.

## 4. Table definitions

| Table | Purpose |
|---|---|
| `raw.customers` | Customer identification and location information |
| `raw.orders` | Order details, status, and timestamps |
| `raw.order_items` | Individual products associated with orders |
| `raw.payments` | Payment transaction details for orders |
| `raw.products` | Product information and physical attributes |
| `raw.sellers` | Seller identification and location information |
| `raw.reviews` | Customer reviews and feedback related to orders |
| `raw.geolocation` | Geographical information associated with postal-code prefixes |
| `raw.category_translation` | Mapping from Portuguese product categories to English translations |

### Table summary and key relationships

| Table | Rows | Primary key candidate | Foreign key relationships / notes |
|---|---:|---|---|
| `raw.orders` | 99,441 | `order_id` (unique in source) | `customer_id` → `raw.customers.customer_id` |
| `raw.customers` | 99,441 | `customer_id` (unique in source) | `customer_unique_id` identifies a buyer across customer records; it is not the `customer_id` foreign-key target |
| `raw.order_items` | 112,650 | (`order_id`, `order_item_id`) (unique in source) | `order_id` → `raw.orders.order_id`; `product_id` → `raw.products.product_id`; `seller_id` → `raw.sellers.seller_id` |
| `raw.products` | 32,951 | `product_id` (unique in source) | `product_category_name` → `raw.category_translation.product_category_name` when a translation exists; this is a nullable lookup relationship |
| `raw.payments` | 103,886 | (`order_id`, `payment_sequential`) (unique in source) | `order_id` → `raw.orders.order_id` |
| `raw.sellers` | 3,095 | `seller_id` (unique in source) | `seller_zip_code_prefix` can match multiple `raw.geolocation` rows; it is not a unique-key relationship |
| `raw.reviews` | 99,224 | (`review_id`, `order_id`) (unique in source) | `order_id` → `raw.orders.order_id`; `review_id` alone is not unique (789 repeated groups, 814 extra rows) |
| `raw.geolocation` | 1,000,163 | No reliable candidate identified | `geolocation_zip_code_prefix` repeats and may correspond to multiple coordinate rows; use as a lookup, not a unique key |
| `raw.category_translation` | 71 | `product_category_name` (unique in source) | Referenced by `raw.products.product_category_name` where the product category is populated and translated |

These are candidate relationships inferred from the source data. The current `CREATE TABLE` script does not declare primary-key or foreign-key constraints. In particular, `review_id` alone is not unique, and geolocation postal-code prefixes are repeated. Profiling also identified repeated complete geolocation rows; evaluate deduplication in the Silver layer rather than changing the raw source.

### Important relationships

| Parent table | Child table | Relationship |
|---|---|---|
| `raw.customers` | `raw.orders` | `customer_id` |
| `raw.orders` | `raw.order_items` | `order_id` |
| `raw.orders` | `raw.payments` | `order_id` |
| `raw.orders` | `raw.reviews` | `order_id` |
| `raw.products` | `raw.order_items` | `product_id` |
| `raw.sellers` | `raw.order_items` | `seller_id` |
| `raw.category_translation` | `raw.products` | `product_category_name` (nullable; not every product category has a translation) |

## 5. Column definitions

### 5.1 `raw.orders`

Missing values: `order_approved_at` 160; `order_delivered_carrier_date` 1,783; `order_delivered_customer_date` 2,965. Other columns have no blank values in the source file.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `order_id` | Order identifier; primary-key candidate | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `customer_id` | Customer record associated with the order | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `order_status` | Source order status | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `order_purchase_timestamp` | Time the order was placed | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 0 |
| `order_approved_at` | Time the order was approved | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 160 |
| `order_delivered_carrier_date` | Time the order was handed to the carrier | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 1,783 |
| `order_delivered_customer_date` | Time the order was delivered to the customer | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 2,965 |
| `order_estimated_delivery_date` | Estimated delivery time | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 0 |

### 5.2 `raw.customers`

No blank values were observed in the source file.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `customer_id` | Customer record identifier; primary-key candidate | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `customer_unique_id` | Identifier grouping records for the same buyer | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `customer_zip_code_prefix` | Customer postal-code prefix; preserve leading zeroes | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `customer_city` | Customer city | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `customer_state` | Customer state code | CSV text / PostgreSQL `TEXT` | `CHAR(2)` | 0 |

### 5.3 `raw.order_items`

No blank values were observed in the source file.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `order_id` | Order containing the item; part of composite key | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `order_item_id` | Item sequence within the order; part of composite key | CSV text / PostgreSQL `TEXT` | `INTEGER` | 0 |
| `product_id` | Product sold | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `seller_id` | Seller fulfilling the item | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `shipping_limit_date` | Latest shipping date/time for the item | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 0 |
| `price` | Item price, excluding freight | CSV text / PostgreSQL `TEXT` | `NUMERIC(12,2)` | 0 |
| `freight_value` | Freight charge for the item | CSV text / PostgreSQL `TEXT` | `NUMERIC(12,2)` | 0 |

### 5.4 `raw.products`

Missing values: `product_category_name`, `product_name_lenght`, `product_description_lenght`, and `product_photos_qty` each have 610; `product_weight_g`, `product_length_cm`, `product_height_cm`, and `product_width_cm` each have 2. The source column names `lenght` are retained as supplied.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `product_id` | Product identifier; primary-key candidate | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `product_category_name` | Source-language product category | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 610 |
| `product_name_lenght` | Product-name character count (source spelling) | CSV text / PostgreSQL `TEXT` | `INTEGER` | 610 |
| `product_description_lenght` | Product-description character count (source spelling) | CSV text / PostgreSQL `TEXT` | `INTEGER` | 610 |
| `product_photos_qty` | Number of product photos | CSV text / PostgreSQL `TEXT` | `INTEGER` | 610 |
| `product_weight_g` | Product weight in grams | CSV text / PostgreSQL `TEXT` | `NUMERIC` | 2 |
| `product_length_cm` | Product length in centimeters | CSV text / PostgreSQL `TEXT` | `NUMERIC` | 2 |
| `product_height_cm` | Product height in centimeters | CSV text / PostgreSQL `TEXT` | `NUMERIC` | 2 |
| `product_width_cm` | Product width in centimeters | CSV text / PostgreSQL `TEXT` | `NUMERIC` | 2 |

### 5.5 `raw.payments`

No blank values were observed in the source file.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `order_id` | Order associated with the payment; part of composite key | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `payment_sequential` | Payment sequence within the order; part of composite key | CSV text / PostgreSQL `TEXT` | `INTEGER` | 0 |
| `payment_type` | Payment method | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `payment_installments` | Number of installments | CSV text / PostgreSQL `TEXT` | `INTEGER` | 0 |
| `payment_value` | Payment amount | CSV text / PostgreSQL `TEXT` | `NUMERIC(12,2)` | 0 |

### 5.6 `raw.sellers`

No blank values were observed in the source file.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `seller_id` | Seller identifier; primary-key candidate | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `seller_zip_code_prefix` | Seller postal-code prefix; preserve leading zeroes | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `seller_city` | Seller city | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `seller_state` | Seller state code | CSV text / PostgreSQL `TEXT` | `CHAR(2)` | 0 |

### 5.7 `raw.reviews`

Missing values: `review_comment_title` 87,658 and `review_comment_message` 58,274. These are optional comment fields. Other columns have no blank values in the source file. `review_id` repeats, so it should not be used alone as a primary key candidate.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `review_id` | Review identifier; repeats in source | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `order_id` | Order associated with the review; part of composite key | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `review_score` | Numeric review rating | CSV text / PostgreSQL `TEXT` | `SMALLINT` | 0 |
| `review_comment_title` | Optional review title | CSV text / PostgreSQL `TEXT` | `TEXT` | 87,658 |
| `review_comment_message` | Optional review message | CSV text / PostgreSQL `TEXT` | `TEXT` | 58,274 |
| `review_creation_date` | Date/time the review was created | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 0 |
| `review_answer_timestamp` | Date/time the review was answered | CSV text / PostgreSQL `TEXT` | `TIMESTAMP` | 0 |

### 5.8 `raw.geolocation`

No blank values were observed in the source file. Postal-code prefixes repeat, so no primary-key candidate is identified.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `geolocation_zip_code_prefix` | Postal-code prefix for the location record | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `geolocation_lat` | Latitude coordinate | CSV text / PostgreSQL `TEXT` | `NUMERIC(10,7)` | 0 |
| `geolocation_lng` | Longitude coordinate | CSV text / PostgreSQL `TEXT` | `NUMERIC(10,7)` | 0 |
| `geolocation_city` | City associated with the location record | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `geolocation_state` | State code associated with the location record | CSV text / PostgreSQL `TEXT` | `CHAR(2)` | 0 |

### 5.9 `raw.category_translation`

No blank values were observed in the source file. `product_category_name` is unique in this 71-row lookup and is the primary-key candidate.

| Column | Description | Original / loaded type | Expected type | Missing |
|---|---|---|---|---:|
| `product_category_name` | Source-language category identifier; primary-key candidate | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |
| `product_category_name_english` | English translation of the category | CSV text / PostgreSQL `TEXT` | `VARCHAR` | 0 |

## 6. Important Data Engineering Notes

1. Raw source data is preserved in the `raw` schema.
2. Source columns are initially stored as `TEXT`; type conversion is handled in downstream transformation stages.
3. Use `customer_unique_id` when analyzing distinct underlying customers across customer records.
4. `review_id` has repeated values and must not be assumed to be a unique key by itself.
5. Some product categories do not have English translations, and some products have no category value.
6. Geolocation contains repeated complete records; evaluate deduplication during Silver-layer processing.
7. Data-quality issues should be flagged and handled downstream rather than silently deleting source records or overwriting original values.
