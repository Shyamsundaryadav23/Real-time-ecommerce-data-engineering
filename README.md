# Real-Time E-Commerce Data Engineering Platform

An end-to-end data engineering project designed to process historical and simulated real-time e-commerce data using Python, SQL, PySpark, Apache Kafka, Airflow, and AWS.

## Project Overview

This project uses the Olist Brazilian E-Commerce Dataset to build a scalable data engineering platform supporting batch processing and simulated streaming analytics.

The platform aims to ingest raw e-commerce data, validate and transform records, store processed data in a data lake, and generate business insights.

The project follows a Bronze, Silver, and Gold data lake architecture.

## Project Objectives

- Build an end-to-end batch data pipeline.
- Develop a simulated real-time event ingestion pipeline.
- Perform data cleaning and transformation using Python and PySpark.
- Implement data quality validation.
- Store data in a cloud-based data lake using Amazon S3.
- Orchestrate workflows using Apache Airflow.
- Enable analytical queries using AWS Glue Data Catalog and Amazon Athena.
- Generate business insights from e-commerce transactions.

## Dataset

**Source:** Olist Brazilian E-Commerce Dataset

https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

The dataset contains historical e-commerce information, including:

- Customers
- Orders
- Order items
- Payments
- Products
- Sellers
- Reviews
- Geolocation
- Product category translations

The historical dataset covers September 2016 to October 2018.

Simulated streaming events will be generated separately and clearly distinguished from historical source records.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and event generation |
| PostgreSQL | Initial relational database and SQL analysis |
| SQL | Data profiling and business analytics |
| PySpark | Distributed data processing |
| Apache Kafka / AWS Kinesis | Streaming event ingestion |
| Apache Airflow | Workflow orchestration |
| Amazon S3 | Cloud data lake storage |
| AWS Glue | Data catalog and ETL |
| Amazon Athena | Serverless SQL analytics |
| Docker | Local development environment |
| Git and GitHub | Version control |

## Architecture

### Batch Pipeline

```text
Olist CSV Dataset
       |
       v
Python Ingestion
       |
       v
Amazon S3 - Bronze
       |
       v
PySpark / AWS Glue
       |
       v
Data Cleaning and Validation
       |
       v
Amazon S3 - Silver
       |
       v
Business Aggregations
       |
       v
Amazon S3 - Gold
       |
       v
Glue Data Catalog
       |
       v
Amazon Athena
```

### Simulated Streaming Pipeline

```text
Python Event Producer
       |
       v
Kafka / AWS Kinesis
       |
       v
Streaming Processing
       |
       v
Amazon S3 - Bronze
       |
       v
Data Validation and Transformation
       |
       v
Amazon S3 - Silver
       |
       v
Gold Analytics
       |
       v
Amazon Athena
```

## Data Lake Architecture

| Layer | Purpose |
|---|---|
| Bronze | Stores ingested source data with minimal modification |
| Silver | Stores cleaned, validated, standardized, and deduplicated data |
| Gold | Stores business-ready analytical datasets and aggregations |

## Project Documentation

| Document | Description |
|---|---|
| [Data Dictionary](docs/data_dictionary.md) | Description of all nine source tables |
| [Data Quality Report](docs/data_quality_report.md) | Data profiling and validation findings |
| [Business Analytics Report](docs/business_analytics_report.md) | Ten SQL business analytics exercises |

## Local Development Setup

### Prerequisites

- Python 3.12
- PostgreSQL
- pgAdmin 4
- Git
- Visual Studio Code

### Clone the Repository

```bash
git clone https://github.com/Shyamsundaryadav23/Real-time-ecommerce-data-engineering
cd Real-time-ecommerce-data-engineering
```

### Python Environment

```bash
python -m venv venv
```

Windows:

```bash
venv\Scripts\activate
```

Install the required packages when the project requirements file is available:

```bash
pip install -r requirements.txt
```

### Database Setup

1. Install and start PostgreSQL.
2. Create the `ecommerce_db` database.
3. Create the `raw` schema.
4. Execute the SQL scripts in the `sql/` directory in the required order.
5. Import the source CSV files into the raw tables.

## Data Quality Approach

The project preserves original source data and investigates data quality issues before applying downstream transformations.

Validation areas include:

- Missing values
- Duplicate identifiers
- Referential integrity
- Numeric data validation
- Timestamp format validation
- Timestamp chronology
- Category translation completeness

## Important Design Principles

- Preserve raw source data.
- Keep historical and simulated streaming data distinguishable.
- Use reproducible data transformations.
- Apply data quality checks before publishing analytical datasets.
- Use appropriate partitioning and columnar formats such as Parquet.
- Avoid duplicate processing through idempotent pipeline design.
- Apply least-privilege permissions and protect credentials.

## Future Enhancements

- Real-time order and payment monitoring
- Customer purchase behavior analytics
- Delivery delay monitoring
- Automated data quality monitoring
- Incremental data processing
- Cloud-based pipeline orchestration
- Cost monitoring and optimization


