

\# Kafka-Based Real-Time E-Commerce Streaming Pipeline



\## 1. Overview



This project implements a simulated real-time e-commerce streaming pipeline using Apache Kafka, Python, PySpark Structured Streaming, Amazon S3, and Amazon Athena.



The pipeline replays historical Olist order records as Kafka events, processes them through Bronze, Silver, and Gold data lake layers, and makes the resulting data available for analytical queries.



The streaming implementation is separate from the historical batch and incremental pipelines.



\## 2. Architecture



```text

Olist Processed Orders CSV

&nbsp;         |

&nbsp;         v

&nbsp;  Python Kafka Producer

&nbsp;         |

&nbsp;         v

&nbsp;  Apache Kafka Broker

&nbsp;  Topic: ecommerce.orders

&nbsp;         |

&nbsp;         v

&nbsp;  Python Kafka Consumer

&nbsp;         |

&nbsp;         v

&nbsp;  Amazon S3 - Bronze

&nbsp;  JSONL Event Files

&nbsp;         |

&nbsp;         v

&nbsp;  Spark Structured Streaming

&nbsp;         |

&nbsp;         v

&nbsp;  Local Silver Parquet

&nbsp;         |

&nbsp;         v

&nbsp;  Amazon S3 - Silver

&nbsp;         |

&nbsp;         v

&nbsp;  PySpark Gold Transformation

&nbsp;         |

&nbsp;         v

&nbsp;  Amazon S3 - Gold

&nbsp;         |

&nbsp;         v

&nbsp;  AWS Glue Data Catalog

&nbsp;         |

&nbsp;         v

&nbsp;  Amazon Athena

&nbsp;  Business Analytics

```



\## 3. Technologies Used



| Technology | Purpose |

|---|---|

| Python | Event production and consumption |

| Apache Kafka 4.1.1 | Event streaming platform |

| kafka-python 2.2.15 | Python Kafka client |

| PySpark 4.3.0 | Distributed data processing |

| Spark Structured Streaming | Kafka event processing |

| Amazon S3 | Data lake storage |

| AWS Glue Data Catalog | Table metadata |

| Amazon Athena | SQL analytics |

| Docker | Kafka container deployment |

| Parquet | Columnar storage format |

| JSONL | Streaming Bronze event format |



\## 4. Kafka Configuration



\- Kafka version: 4.1.1

\- Deployment: Docker container

\- Container: ecommerce-kafka

\- Bootstrap server: localhost:9092

\- Topic: ecommerce.orders

\- Partitions: 3

\- Replication factor: 1



The producer publishes JSON event messages using order\_id as the Kafka message key.



Each event contains:



\- event\_id

\- event\_type

\- source

\- event\_timestamp

\- data



The data field contains the original order record.



\## 5. Bronze Layer



The Python Kafka consumer reads events from ecommerce.orders.



It:

1\. Consumes Kafka messages.

2\. Serializes events into JSONL format.

3\. Writes the batch to a local file.

4\. Uploads the file to Amazon S3.

5\. Verifies the uploaded object.

6\. Commits Kafka offsets after successful upload.



S3 location:



`s3://olist-ecommerce-data-lake-2026/bronze/streaming/orders/`



Format: JSONL



Test result:

\- Events consumed: 100

\- Events uploaded: 100

\- Failed events: 0

\- Uploaded file size: 53,240 bytes



\## 6. Silver Layer



Spark Structured Streaming reads events directly from Kafka.



Processing includes:

\- Parsing JSON event envelopes.

\- Extracting order attributes.

\- Converting timestamps and dates.

\- Handling empty or invalid timestamp values safely.

\- Filtering records with missing order\_id or customer\_id.

\- Adding ingestion\_timestamp.

\- Writing Parquet files.

\- Maintaining a streaming checkpoint.



The test used availableNow trigger mode to process available Kafka records and terminate.



S3 location:



`s3://olist-ecommerce-data-lake-2026/silver/streaming/orders/`



Format: Parquet with Snappy compression.



Test result:

\- Records processed: 100

\- Distinct orders: 100

\- Missing approval timestamps: 0

\- Parquet files uploaded: 4

\- Upload failures: 0



\## 7. Gold Layer



The Gold transformation uses the same business logic and schema as the historical fact\_orders table.



Derived attributes include:



\- order\_date\_key

\- delivery\_days

\- estimated\_delivery\_days

\- is\_delivered\_late



The transformation calculates delivery duration and identifies late deliveries by comparing actual delivery dates with estimated delivery dates.



S3 location:



`s3://olist-ecommerce-data-lake-2026/gold/streaming/fact\_orders/`



Format: Parquet with Snappy compression.



Test result:

\- Orders processed: 100

\- Distinct order IDs: 100

\- Null order IDs: 0

\- Parquet files uploaded: 2

\- Upload failures: 0

\- Gold schema validation: PASSED



\## 8. Athena Integration



Created the Athena external table:



`olist\_ecommerce\_warehouse.fact\_orders\_streaming`



The table reads Parquet files directly from the streaming Gold S3 prefix.



\### Data validation



| Validation | Result |

|---|---:|

| Total orders | 100 |

| Distinct orders | 100 |

| Null order IDs | 0 |



\### Business analytics



Order status analysis:



| Order Status | Orders | Average Delivery Days | Late Deliveries |

|---|---:|---:|---:|

| delivered | 98 | 12.04 | 6 |

| shipped | 1 | NULL | 0 |

| invoiced | 1 | NULL | 0 |



The NULL average delivery duration for shipped and invoiced orders is expected because those orders have not yet been delivered.



\## 9. Project S3 Data Lake Structure



```text

olist-ecommerce-data-lake-2026/

|

+-- bronze/

|   +-- streaming/

|       +-- orders/

|           +-- orders\_stream\_\*.jsonl

|

+-- silver/

|   +-- streaming/

|       +-- orders/

|           +-- part-\*.snappy.parquet

|

+-- gold/

&nbsp;   +-- streaming/

&nbsp;       +-- fact\_orders/

&nbsp;           +-- part-\*.snappy.parquet

```



\## 10. Important Implementation Details



\- Kafka producer and consumer are implemented in Python.

\- Kafka offsets are committed only after successful S3 Bronze upload.

\- Spark Structured Streaming uses checkpointing for recovery.

\- Silver and Gold data are stored in Parquet format.

\- Gold transformation maintains compatibility with the historical fact\_orders schema.

\- Athena queries the streaming Gold dataset independently of historical Gold tables.



\## 11. Current Scope and Limitations



This implementation demonstrates a working streaming architecture using historical Olist data replayed as Kafka events.



The current validation run is intentionally limited to 100 events.



The Kafka deployment uses a single broker and replication factor 1. It is suitable for local development and demonstration, not production high availability.



The Spark job currently uses availableNow trigger mode. It processes available events and terminates rather than running continuously.



The pipeline demonstrates the streaming data flow, but does not represent a live e-commerce event source.



\## 12. Conclusion



The project successfully demonstrates an end-to-end streaming data pipeline using Apache Kafka, Python, Spark Structured Streaming, Amazon S3, and Athena.



One hundred test events were consumed, processed through Bronze, Silver, and Gold, and made queryable in Athena.



The implementation complements the historical batch and incremental pipelines and demonstrates practical knowledge of modern data engineering architecture.
