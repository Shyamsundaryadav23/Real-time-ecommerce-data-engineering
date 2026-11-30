# Real-Time E-Commerce Data Engineering Platform

An end-to-end data engineering project that implements historical batch processing, incremental ETL, simulated event streaming, cloud data lake storage, orchestration and analytical querying using Python, PySpark, Apache Kafka, Apache Airflow and AWS.

**GitHub Repository:** [Real-Time E-Commerce Data Engineering](https://github.com/Shyamsundaryadav23/Real-time-ecommerce-data-engineering)

---

## 1. Project Overview

The objective of this project is to build an industry-style e-commerce data engineering platform that processes historical and incoming order data and converts raw datasets into analytics-ready data.

The platform supports three processing approaches:

1. **Historical Batch Processing:** Processes the original Olist e-commerce datasets.
2. **Incremental Processing:** Processes data in independent batches using checksums, batch tracking and watermarks.
3. **Streaming Processing:** Simulates incoming order events using Kafka and processes them through Spark Structured Streaming.

Processed data is organized into a three-layer data lake architecture:

- Bronze: Raw ingested data.
- Silver: Cleaned, standardized and validated data.
- Gold: Business-ready analytical datasets.

Amazon S3 is used as the data lake, AWS Glue Data Catalog stores table metadata, Amazon Athena provides SQL-based analytics, and Apache Airflow orchestrates S3 validation tasks.

**Important:** Streaming is demonstrated using historical event replay, not a live production e-commerce event source. The project demonstrates the streaming architecture and processing workflow using a controlled test of 100 events.

## 2. Business Problem

E-commerce platforms generate data from multiple business activities:

- Customer registration
- Order placement
- Product purchases
- Payment transactions
- Seller activity
- Product reviews
- Order delivery

Raw data from these activities may contain missing values, duplicates, inconsistent timestamps and invalid records.

The business needs a reliable data platform to:

- Ingest data from multiple datasets.
- Validate and clean incoming records.
- Handle invalid and duplicate records.
- Process historical and incremental data.
- Support event-based streaming.
- Store structured analytical datasets.
- Generate business insights using SQL.

This project addresses these requirements through a modular data engineering architecture.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.12 | Data ingestion, validation and pipeline development |
| PostgreSQL | Relational database and raw data storage |
| SQL | Data analysis and warehouse queries |
| PySpark 4.3.0 | Distributed data transformation |
| Apache Kafka 4.1.1 | Event streaming and message handling |
| Spark Structured Streaming | Streaming event processing |
| Amazon S3 | Cloud data lake storage |
| AWS Glue Data Catalog | Metadata and table catalog |
| Amazon Athena | Serverless SQL analytics |
| Apache Airflow 3.4.0 | Workflow orchestration and S3 validation |
| Docker | Containerization and service management |
| Git and GitHub | Version control and project management |

## 4. High-Level Architecture

```text
                   OLIST E-COMMERCE DATASET
                              |
                 +------------+------------+
                 |            |            |
              Historical   Incremental   Event Replay
                Data         Batches       Events
                 |            |            |
                 v            v            v
              Python       Python       Kafka Producer
              Ingestion    Generator         |
                 |            |          Kafka Topic
                 |            |          ecommerce.orders
                 |            |               |
                 |            |          Kafka Consumer
                 |            |               |
                 +------------+---------------+
                              |
                              v
                        AWS S3 BRONZE
                              |
                              v
                      PYSPARK PROCESSING
                              |
                              v
                        AWS S3 SILVER
                              |
                              v
                      PYSPARK TRANSFORMS
                              |
                              v
                         AWS S3 GOLD
                              |
                    +---------+---------+
                    |                   |
                    v                   v
              AWS GLUE CATALOG      AIRFLOW
                    |             S3 Validation
                    v
               AMAZON ATHENA
                    |
                    v
              BUSINESS ANALYTICS
```

### Architecture Explanation

**Step 1 – Data Ingestion**

Python reads the raw CSV datasets, performs schema and data quality validation, and prepares records for downstream processing.

**Step 2 – Bronze Layer**

Raw datasets and streaming event files are uploaded to Amazon S3.

**Step 3 – Silver Layer**

PySpark applies data cleaning, standardization, schema enforcement, duplicate handling and transformations.

**Step 4 – Gold Layer**

Business-oriented fact and dimension datasets are generated for analytical workloads.

**Step 5 – Analytics**

Glue Catalog provides table metadata, while Athena queries the Parquet datasets stored in S3.

**Step 6 – Orchestration**

Airflow executes tasks that validate the existence and contents of the Bronze, Silver and Gold S3 layers.

---

## 5. Dataset Description

The project uses the public Olist Brazilian E-Commerce dataset.

It contains nine primary CSV datasets:

| Dataset | Description | Source Records |
|---|---|---:|
| Customers | Customer information | 99,441 |
| Orders | Order transactions | 99,441 |
| Order Items | Products included in orders | 112,650 |
| Payments | Payment transactions | 103,886 |
| Products | Product details | 32,951 |
| Sellers | Seller information | 3,095 |
| Reviews | Customer reviews | 99,224 |
| Geolocation | ZIP prefix and location information | 1,000,163 |
| Category Translation | Product category translations | 71 |

The dataset contains Brazilian e-commerce transactions. Original monetary values are retained in Brazilian Real (BRL).

---

## 6. Historical Batch Processing

### 6.1 PostgreSQL and Python Ingestion

Created a PostgreSQL database named:

`ecommerce_db`

The raw datasets were loaded into relational tables.

Implemented a reusable Python ingestion framework with modules for:

- CSV, JSON and NDJSON reading.
- Data ingestion management.
- Type conversion and cleaning.
- Schema and dataset validation.
- Data quality processing.
- Rejected-record management.
- Logging and error handling.
- Pipeline execution.

### 6.2 Data Quality Validation

Implemented checks for:

- Missing values.
- Duplicate identifiers.
- Invalid numeric values.
- Timestamp validation.
- Order chronology anomalies.
- Foreign key consistency.
- Product category mapping.
- Duplicate geolocation records.

Examples of identified issues:

| Data quality issue | Findings |
|---|---:|
| Order chronology anomalies | 1,382 |
| Invalid payment installment records | 2 |
| Missing or unmatched product categories | 623 |
| Repeated review ID rows requiring duplicate handling | 1,603 |
| Exact duplicate geolocation rows | 261,831 |

Invalid records are handled through rejection and quality-flagging mechanisms rather than silently discarded.

**Python ingestion tests:** 25 tests passed. The master ingestion output validation also passed for all nine datasets.

### 6.3 AWS S3 Bronze Layer

Created the S3 data lake bucket:

`olist-ecommerce-data-lake-2026`

AWS Region: `ap-south-1` (Mumbai).

Uploaded all nine raw datasets into the Bronze layer.

Implemented:

- Reusable S3 uploader.
- Object-size verification.
- Manifest tracking.
- SHA-256 checksums.
- Batch metadata.
- Upload status management.

### 6.4 PySpark Silver Layer

Implemented reusable PySpark components:

- Silver Data Reader.
- Silver Transformer.
- Silver Data Writer.

Transformations include:

- Explicit schema enforcement.
- Data type standardization.
- Data cleaning.
- Product category enrichment.
- Review duplicate flagging.
- Metadata handling.
- Parquet output using Snappy compression.
- Partitioning of selected date-based datasets.

Historical Silver dataset row counts:

| Dataset | Silver Records |
|---|---:|
| Customers | 99,441 |
| Orders | 98,059 |
| Order Items | 112,650 |
| Payments | 103,884 |
| Products | 32,951 |
| Sellers | 3,095 |
| Reviews | 99,224 |
| Geolocation | 738,332 |
| Category Translation | 71 |

Uploaded the processed Silver Parquet datasets to S3 and verified the uploaded objects.

### 6.5 PySpark Gold Layer

Designed a dimensional warehouse model with seven tables.

**Dimension tables:**

- `dim_customers`
- `dim_products`
- `dim_sellers`
- `dim_date`

**Fact tables:**

- `fact_orders`
- `fact_order_items`
- `fact_payments`

The Gold layer supports analytical queries through fact and dimension relationships.

Validation includes:

- Schema validation.
- Primary key uniqueness.
- Null key checks.
- Foreign key checks.
- Orphan record reconciliation.

Historical Gold row counts:

| Table | Records |
|---|---:|
| dim_customers | 99,441 |
| dim_products | 32,951 |
| dim_sellers | 3,095 |
| dim_date | 774 |
| fact_orders | 98,059 |
| fact_order_items | 112,650 |
| fact_payments | 103,884 |

---

## 7. Incremental Data Processing

The incremental pipeline simulates the arrival of new data in chronological batches.

### 7.1 Batch Generation

Processed order data is split into four batches:

- batch_01
- batch_02
- batch_03
- batch_04

Associated order items, payments and reviews are assigned to the same batch as their parent orders.

### 7.2 Incremental Bronze

Implemented a batch uploader that:

- Uploads each batch to S3.
- Tracks batch IDs.
- Calculates SHA-256 checksums.
- Tracks maximum order timestamps.
- Maintains ingestion watermarks.
- Records successful and failed uploads.
- Avoids unnecessary uploads when data is unchanged.

S3 location:

`bronze/incremental/`

### 7.3 Incremental Silver

Each batch is independently processed using PySpark.

The pipeline uses:

- Explicit schemas.
- Bronze batch readers.
- Silver transformations.
- Staging directories.
- Final directory publication.
- Independent batch status tracking.

All four batches passed Silver validation.

| Dataset | Total Records Across Four Batches |
|---|---:|
| Orders | 98,059 |
| Order Items | 111,049 |
| Payments | 102,452 |
| Reviews | 97,848 |

### 7.4 Incremental Gold

Reused the historical Gold transformation schemas to create three incremental fact datasets:

- `fact_orders`
- `fact_order_items`
- `fact_payments`

Implemented validation for keys, foreign keys and schema consistency.

The four batches were reconciled together:

| Gold Table | Total Records |
|---|---:|
| fact_orders | 98,059 |
| fact_order_items | 111,049 |
| fact_payments | 102,452 |

All four batches were successfully uploaded to S3 Gold.

### 7.5 Incremental Athena Integration

Created 12 batch-specific Athena external tables:

- Three tables for each of four batches.
- Three unified views using `UNION ALL`.

Unified views:

- `fact_orders_incremental`
- `fact_order_items_incremental`
- `fact_payments_incremental`

Validated the combined counts and duplicate business keys.

Total incremental fact records: **311,560**.

Historical Gold tables remain separate and unchanged.

---

## 8. Kafka-Based Streaming Pipeline

Implemented a simulated event-driven order processing pipeline using Apache Kafka.

### 8.1 Kafka Setup

Used Apache Kafka 4.1.1 in KRaft mode with a single broker.

Created the topic:

`ecommerce.orders`

Topic configuration:

- Partitions: 3
- Replication factor: 1

Kafka runs in Docker with a persistent named volume mounted at `/tmp/kafka-logs`, Kafka's configured log directory.

The persistent storage configuration was verified by restarting Kafka and confirming that the topic remained available.

### 8.2 Python Kafka Producer

Implemented:

`streaming/producer/order_producer.py`

The producer:

- Reads processed order data.
- Creates JSON event envelopes.
- Includes event ID, event type, source, timestamp and order data.
- Uses order ID as the Kafka message key.
- Publishes messages to `ecommerce.orders`.

Tested successfully with 100 events.

### 8.3 Python Kafka Consumer

Implemented:

`streaming/consumer/order_consumer.py`

The consumer:

- Subscribes to the Kafka topic.
- Uses a consumer group.
- Reads and deserializes JSON events.
- Writes events into JSONL files.
- Uploads files to S3 Bronze.
- Commits Kafka offsets after successful S3 upload.

The 100-event test completed successfully with zero failed events.

S3 location:

`bronze/streaming/orders/`

### 8.4 Spark Structured Streaming

Implemented:

`streaming/consumer/spark_order_stream.py`

The Spark streaming job:

- Reads messages from Kafka.
- Parses JSON event envelopes.
- Applies a defined schema.
- Handles empty and invalid timestamp values safely.
- Extracts order attributes.
- Adds ingestion timestamps.
- Writes Parquet output.
- Uses checkpointing to track processing progress.

The pipeline uses an `availableNow` trigger to process available events and then terminate.

Test results:

- Events processed: 100
- Distinct orders: 100
- Missing approval timestamps: 0

Silver S3 location:

`silver/streaming/orders/`

### 8.5 Streaming Gold Transformation

Implemented:

`streaming/consumer/streaming_gold_transformer.py`

Transforms streaming Silver data into the analytical `fact_orders` structure.

Validations:

- Total orders: 100
- Distinct orders: 100
- Null order IDs: 0
- Schema validation: Passed

Uploaded the resulting Parquet files to:

`gold/streaming/fact_orders/`

### 8.6 Streaming Athena Analytics

Created the Athena table:

`olist_ecommerce_warehouse.fact_orders_streaming`

Validated 100 records with 100 distinct order IDs and zero null order IDs.

Example business query:

```sql
SELECT
    order_status,
    COUNT(*) AS total_orders,
    ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
    COUNT_IF(is_delivered_late = TRUE) AS late_deliveries
FROM olist_ecommerce_warehouse.fact_orders_streaming
GROUP BY order_status
ORDER BY total_orders DESC;
```

This query provides order status distribution, average delivery duration and late delivery counts.

---

## 9. Apache Airflow Orchestration

Implemented Apache Airflow 3.4.0 using Docker Compose.

Services include:

- Airflow API Server.
- Airflow Scheduler.
- Airflow DAG Processor.
- Airflow Worker.
- Airflow Triggerer.
- PostgreSQL.
- Redis.

Created the DAG:

`ecommerce_data_lake_validation`

The DAG validates the three primary S3 layers:

- Bronze.
- Silver.
- Gold.

The validation checks S3 object availability and reports layer status.

Successful DAG test results:

| Layer | Objects Validated | Status |
|---|---:|---|
| Bronze | 16 | SUCCESS |
| Silver | 812 | SUCCESS |
| Gold | 12 | SUCCESS |

The final validation summary task also completed successfully.

**Scope clarification:** The current Airflow DAG validates S3 layers. The Python, PySpark, Kafka and Athena workflows have been executed and validated separately; the DAG does not orchestrate every processing stage.

---

## 10. AWS Data Lake Structure

The primary S3 structure is:

```text
s3://olist-ecommerce-data-lake-2026/

    bronze/
        customers/
        orders/
        order_items/
        payments/
        products/
        sellers/
        reviews/
        geolocation/
        category_translation/

        incremental/
        streaming/

    silver/
        customers/
        orders/
        order_items/
        payments/
        products/
        sellers/
        reviews/
        geolocation/
        category_translation/

        incremental/
        streaming/

    gold/
        dim_customers/
        dim_products/
        dim_sellers/
        dim_date/
        fact_orders/
        fact_order_items/
        fact_payments/

        incremental/
        streaming/

    athena-results/
```

Glue database:

`olist_ecommerce_warehouse`

Athena queries are executed against the registered external tables and views.

---

## 11. Data Reliability and Engineering Practices

The project incorporates several important data engineering practices:

| Practice | Implementation |
|---|---|
| Schema enforcement | Explicit PySpark schemas |
| Data quality | Null, duplicate, type and chronology checks |
| Error handling | Rejected records and logging |
| Idempotency | Checksum-aware uploads and batch tracking |
| Incremental processing | Batch IDs and watermarks |
| Data reconciliation | Row counts and key validation |
| Storage optimization | Parquet and Snappy compression |
| Atomic publication | Staging and final directory workflow |
| Streaming reliability | Kafka offsets and Spark checkpoints |
| Cloud security | IAM permissions and private S3 bucket configuration |
| Version control | Git and GitHub |

---

## 12. Project Folder Structure

The repository is organized into reusable modules.

```text
Real-time-ecommerce-data-engineering/
│
├── config/
│
├── data/
│   ├── raw/
│   ├── staging/
│   ├── processed/
│   ├── rejected/
│   ├── incremental/
│   ├── silver/
│   └── gold/
│
├── ingestion/
│   ├── aws/
│   ├── gold/
│   ├── incremental/
│   ├── metadata/
│   └── [ingestion and transformation modules]
│
├── streaming/
│   ├── config/
│   ├── producer/
│   ├── consumer/
│   ├── docker-compose.yaml
│   └── requirements.txt
│
├── airflow/
│   ├── dags/
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   └── requirements.txt
│
├── sql/
│   └── athena/
│
├── tests/
│
├── docs/
│   ├── data_dictionary.md
│   ├── data_quality_findings.md
│   ├── ingestion_framework.md
│   ├── incremental_data_pipeline.md
│   ├── athena_incremental_gold.md
│   └── kafka_streaming_pipeline.md
│
├── requirements.txt
├── .gitignore
└── README.md
```

Generated data, credentials, local logs, virtual environments and other sensitive or temporary files should not be committed.

---

## 13. Running the Project

### Prerequisites

- Python 3.12
- PostgreSQL
- Java 21 for local Spark execution
- Apache Spark 4.3.0
- Hadoop Windows support configuration for local Spark, where required
- Docker Desktop with Linux containers
- AWS CLI v2
- AWS account with appropriate S3 and Athena permissions

### Python Environment

```powershell
python -m venv .venv

.venv\Scripts\Activate.ps1

pip install -r requirements.txt
```

Install streaming dependencies:

```powershell
pip install -r streaming\requirements.txt
```

Configure AWS CLI using a named profile:

```powershell
aws configure --profile olist-project
```

Never commit AWS access keys, credentials, passwords or local `.env` files.

### Kafka

Start Kafka:

```powershell
docker compose -f streaming\docker-compose.yaml up -d
```

Verify the broker:

```powershell
docker ps --filter "name=ecommerce-kafka"
```

Verify the topic:

```powershell
docker exec ecommerce-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Airflow

Start Airflow:

```powershell
docker compose --env-file airflow\.env -f airflow\docker-compose.yaml up -d
```

Open the Airflow interface:

`http://localhost:8081`

Test the validation DAG:

```powershell
docker compose --env-file airflow\.env -f airflow\docker-compose.yaml exec airflow-apiserver airflow dags test ecommerce_data_lake_validation 2026-11-30
```

### Running the Processing Pipelines

The project contains separate runners and modules for:

1. Python ingestion.
2. Historical Silver processing.
3. Historical Gold processing.
4. Incremental batch generation and processing.
5. Incremental S3 uploads.
6. Kafka event production and consumption.
7. Spark Structured Streaming.
8. Streaming Gold transformation.
9. S3 uploads and Athena validation.

Use the corresponding runner scripts and configuration documented in the `ingestion/`, `streaming/`, `sql/` and `docs/` directories. Run them in the documented dependency order.

---

## 14. Important Project Results

| Area | Verified Result |
|---|---|
| Python ingestion | 25 tests passed |
| Master ingestion | All 9 dataset outputs validated |
| Historical Silver | 9 datasets processed |
| Historical Gold | 7 dimensional warehouse tables |
| Incremental pipeline | 4 successful batches |
| Incremental Gold | 311,560 fact records |
| Incremental Athena | 3 unified views validated |
| Kafka streaming | 100 test events published and consumed |
| Streaming Silver | 100 records processed |
| Streaming Gold | 100 unique orders validated |
| Airflow | S3 validation DAG passed |
| Kafka persistence | Topic survived broker restart |
| GitHub | Changes pushed to main branch |

---

## 15. Current Project Limitations and Future Enhancements

This is an end-to-end portfolio implementation, not a production deployment.

Current limitations:

1. Kafka uses a single broker, with replication factor 1.
2. Streaming events are replayed from historical order data.
3. Streaming tests use 100 events.
4. Spark Structured Streaming uses `availableNow`, not a continuously running production stream.
5. Airflow currently validates S3 layers rather than orchestrating the complete pipeline.
6. Glue Catalog tables were registered manually; transformations were executed using local PySpark.
7. Incremental data is simulated using chronological batches.

Possible future enhancements:

- Deploy a multi-broker Kafka cluster.
- Integrate a live order event source.
- Use continuously running streaming jobs.
- Add automated schema evolution.
- Add automated data quality monitoring and alerting.
- Extend Airflow orchestration to the complete ETL lifecycle.
- Deploy Spark processing on managed cloud infrastructure.
- Add CI/CD pipelines and automated deployment.
- Introduce monitoring and observability dashboards.

---

## 16. How to Explain This Project in an Interview

### 30-Second Introduction

"I developed an end-to-end e-commerce data engineering platform using Python, PySpark, Kafka and AWS. It processes historical, incremental and simulated streaming data through Bronze, Silver and Gold layers in Amazon S3. I implemented data quality validation, incremental processing with checksums and watermarks, dimensional modeling, Kafka event processing, Airflow validation and Athena analytics."

### 2-Minute Technical Explanation

"My project uses the Olist e-commerce dataset, which contains customer, order, product, payment, seller, review and geolocation data.

I started by creating a PostgreSQL database and a reusable Python ingestion framework. The framework handles file reading, data cleaning, type conversion, validation, logging and rejected records.

I uploaded raw data into AWS S3 Bronze. I then used PySpark to clean and standardize the data into Silver Parquet files and created Gold fact and dimension tables for analytics.

After that, I implemented an incremental pipeline that splits historical data into four chronological batches. I used batch IDs, SHA-256 checksums, watermarks and validation to support reliable incremental processing.

For streaming, I integrated Kafka with Python producers and consumers. The consumer uploads JSONL event data to S3 Bronze, Spark Structured Streaming processes the Kafka events into Silver, and a Gold transformation creates an analytical fact table.

Finally, I registered tables in Glue Catalog, queried them using Athena and created an Airflow DAG for validating the S3 layers.

The project helped me understand the complete data engineering lifecycle, including ingestion, ETL, data quality, cloud storage, streaming and analytics."

### Resume Project Description

**Real-Time E-Commerce Data Engineering Platform | Python, SQL, PySpark, Kafka, AWS, Airflow**

- Developed an end-to-end data lake architecture using AWS S3 with Bronze, Silver and Gold layers.
- Built reusable Python ingestion modules with schema validation, data quality checks, logging and rejected-record handling.
- Implemented PySpark transformations and dimensional warehouse models using fact and dimension tables.
- Developed incremental ETL pipelines using SHA-256 checksums, batch tracking and watermarks.
- Integrated Kafka producers and consumers with Spark Structured Streaming for simulated real-time order event processing.
- Registered analytical datasets in AWS Glue Catalog and queried them using Amazon Athena.
- Implemented Docker-based Airflow orchestration for S3 layer validation.

---

## 17. Frequently Asked Interview Questions

Prepare to answer these questions:

1. Explain the complete architecture of your project.
2. Why did you choose the Olist dataset?
3. What is a data lake?
4. Explain Bronze, Silver and Gold layers.
5. Why did you use both PostgreSQL and Amazon S3?
6. What is the difference between ETL and ELT?
7. Why did you use PySpark?
8. What is the difference between a fact table and a dimension table?
9. Explain your star schema.
10. How did you handle duplicate records?
11. How did you handle rejected records?
12. What is incremental data loading?
13. What is a watermark?
14. How do SHA-256 checksums help prevent unnecessary processing?
15. What is idempotency?
16. Explain Kafka producers, consumers, topics and partitions.
17. What is a consumer group?
18. What are Kafka offsets?
19. What is Spark Structured Streaming?
20. Why are checkpoints important?
21. What is the difference between batch and streaming?
22. What is AWS Glue Data Catalog?
23. How does Athena query Parquet files in S3?
24. What is an Airflow DAG?
25. What happens if an S3 upload fails?
26. How did you validate your pipeline results?
27. What would you improve before deploying this in production?

---

## 18. Final Project Summary

This project demonstrates practical experience with:

- Python-based data ingestion.
- SQL and PostgreSQL.
- Data cleaning and quality validation.
- PySpark transformations.
- Data lake architecture.
- Dimensional data modeling.
- Batch and incremental ETL.
- Apache Kafka.
- Spark Structured Streaming.
- AWS S3, Glue Catalog and Athena.
- Apache Airflow.
- Docker and GitHub.

**The main learning outcome:** Building a complete data engineering workflow from raw source data to cloud-based, analytics-ready datasets, while understanding data quality, reliability, incremental processing and event-driven architecture.

**Repository:** https://github.com/Shyamsundaryadav23/Real-time-ecommerce-data-engineering