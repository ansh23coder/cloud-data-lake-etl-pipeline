
# Cloud Data Lake ETL and Analytics Pipeline

A batch data engineering project demonstrating a cloud-based data lake using **Amazon S3, AWS Glue, PySpark, AWS Glue Data Catalog, and Amazon Athena**.

## Architecture

```text
CSV Source Data
      |
      v
 Amazon S3 (Raw)
      |
      v
 AWS Glue + PySpark
      |
      +----> Data Validation & Cleaning
      |
      +----> Deduplication
      |
      +----> Data Quarantine
      |
      v
 Amazon S3 (Curated - Parquet)
      |
      v
 AWS Glue Data Catalog
      |
      v
 Amazon Athena (SQL Analytics)
```

## Technologies Used

- Amazon S3
- AWS Glue
- PySpark
- AWS Glue Data Catalog
- Amazon Athena
- Python
- SQL

## Key Features

- CSV to Parquet transformation
- Schema and data type validation
- Null value and business-rule checks
- Duplicate record handling
- Rejected record quarantine
- Incremental processing using Glue Job Bookmarks
- Partitioned data storage
- SQL-based sales analytics using Athena

## Project Structure

```text
cloud-data-lake-etl-pipeline/
├── data/
│   └── orders.csv
├── glue/
│   └── orders_etl_job.py
├── athena/
│   └── analytics_queries.sql
├── docs/
│   ├── Project_Documentation.docx
│   └── validation-checklist.md
├── requirements.txt
└── README.md
```

## Getting Started

1. Clone this repository.
2. Install the required Python dependencies.
3. Upload the sample CSV dataset to Amazon S3.
4. Configure and create an AWS Glue ETL job.
5. Execute the ETL pipeline.
6. Create a Glue Crawler to catalog curated data.
7. Run SQL queries using Amazon Athena.

Refer to `docs/Project_Documentation.docx` for detailed implementation and deployment instructions.

## Project Status

This repository contains sample data, ETL implementation, SQL queries, and AWS deployment instructions. Actual AWS deployment should only be claimed after successful execution in an AWS account.

## Author

**Anupam (@ansh23coder)**

GitHub: [@ansh23coder](https://github.com/ansh23coder)
