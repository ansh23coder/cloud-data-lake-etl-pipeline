<<<<<<< HEAD
# Cloud Data Lake ETL and Analytics Pipeline

A portfolio project demonstrating a batch data lake pipeline with **Amazon S3, AWS Glue, PySpark, AWS Glue Data Catalog, and Amazon Athena**.

> This repository contains runnable sample data, an AWS Glue PySpark job, Athena SQL, validation guidance, and deployment instructions. The repository is not proof of an AWS deployment by itself. Only describe the AWS deployment as completed after you run it in your own AWS account and capture your own evidence.

## Architecture

```text
CSV files
   |
   v
Amazon S3 (raw/ - CSV)
   |
   v
AWS Glue ETL job (PySpark)
   |-- schema/type validation
   |-- null and business-rule checks
   |-- deduplication
   |-- rejected-record quarantine
   |-- Glue job bookmarks for incremental source processing
   |
   +----> S3 (curated/orders/ - partitioned Parquet)
   |
   +----> S3 (quarantine/orders/ - rejected CSV)
                    |
                    v
         Glue Data Catalog (Crawler)
                    |
                    v
              Amazon Athena
```

## Repository structure

```text
cloud-data-lake-etl-pipeline/
├── data/
│   └── orders.csv
├── glue/
│   └── orders_etl_job.py
├── athena/
│   └── analytics_queries.sql
├── docs/
│   └── validation-checklist.md
├── .gitignore
├── requirements.txt
└── README.md
```

## Dataset

`data/orders.csv` is synthetic sample e-commerce order data. It intentionally includes a few invalid rows (missing order ID, invalid amount, missing date, and duplicate order ID) so you can demonstrate data-quality handling.

Columns:
- `order_id`: unique order identifier
- `customer_id`: customer identifier
- `product`: product name
- `quantity`: units ordered
- `unit_price`: price per unit
- `order_date`: date in `YYYY-MM-DD`
- `region`: sales region
- `status`: order status

## 1. Run locally (optional development check)

The AWS Glue job is intended to run in AWS Glue. For a quick local data inspection, Python can read the sample CSV:

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate
pip install -r requirements.txt
python -c "import pandas as pd; print(pd.read_csv('data/orders.csv').head())"
```

The Glue script uses AWS Glue libraries (`awsglue`), which are provided by the managed AWS Glue runtime and are not installed by the requirements file.

## 2. Deploy on AWS

### A. Create an S3 bucket

Create a globally unique bucket, for example `anupam-data-lake-<unique-suffix>`, in one AWS Region. Keep the bucket private and enable block-public-access settings.

Create these prefixes (folders):
```text
raw/orders/
curated/orders/
quarantine/orders/
```

Upload `data/orders.csv` to `raw/orders/orders_batch_001.csv`.

### B. Create an IAM role for Glue

Create a Glue service role (trusted service: `glue.amazonaws.com`). Attach `AWSGlueServiceRole`, then add a narrowly scoped S3 policy for your bucket. For a learning account, grant the role:
- `s3:ListBucket` on the bucket
- `s3:GetObject` on `raw/*`
- `s3:PutObject` on `curated/*` and `quarantine/*`
- `s3:GetObject` on the script location if you store the script in S3

Avoid public access and do not commit access keys to GitHub.

### C. Upload and create the Glue job

1. Upload `glue/orders_etl_job.py` to an S3 script prefix such as `scripts/orders_etl_job.py`.
2. In AWS Glue Studio, create a Spark script job.
3. Select the IAM role, Glue version 4.0 or a compatible current Glue version, and Python 3.
4. Set the script location to the uploaded script.
5. Add these job parameters (replace values with your bucket and database):
   - `--RAW_S3_PATH` = `s3://YOUR_BUCKET/raw/orders/`
   - `--CURATED_S3_PATH` = `s3://YOUR_BUCKET/curated/orders/`
   - `--QUARANTINE_S3_PATH` = `s3://YOUR_BUCKET/quarantine/orders/`
   - `--DATABASE_NAME` = `sales_analytics`
   - `--TABLE_NAME` = `orders`
   - `--enable-job-bookmarks` = `true`
6. Run the job and inspect its logs in CloudWatch.

The job uses Glue job bookmarks on the source DynamicFrame. For repeatable incremental runs, keep the same Glue job name and enable bookmarks. A bookmark tracks source objects processed by Glue; it is not a CDC mechanism for changes inside an already-processed object. Upload each new batch as a new object. Do not rerun a batch with reset bookmarks unless you intentionally want to reprocess it.

### D. Create the Data Catalog table

After a successful run, create an AWS Glue crawler:
- Data source: `s3://YOUR_BUCKET/curated/orders/`
- IAM role: a role that can read the curated prefix and write Glue Catalog metadata
- Database: `sales_analytics`
- Crawler name: `orders-curated-crawler`

Run the crawler. It should create/update the `orders` table and discover the `order_year` and `order_month` partitions.

### E. Query with Athena

1. Open Athena in the same Region.
2. Set the query result location to a private S3 prefix, e.g. `s3://YOUR_BUCKET/athena-results/`.
3. Select database `sales_analytics`.
4. Run queries from `athena/analytics_queries.sql`.

## 3. Incremental processing demo

To demonstrate a second incremental run:
1. Create a new CSV file with a new batch of order records, for example `orders_batch_002.csv`.
2. Upload it to the same `raw/orders/` prefix.
3. Run the same Glue job again without resetting bookmarks.
4. Confirm only the new source object is processed.
5. Run the crawler again if needed, then query Athena.

Glue bookmarks track source files/objects, not row-level updates. If your use case requires updates/deletes to existing records, add a merge strategy such as Apache Iceberg or an explicit upsert process.

## 4. Data quality behavior

The job:
- casts numeric and date columns to expected types
- rejects missing required fields
- rejects non-positive quantity and unit price
- rejects unparseable dates
- calculates `total_amount`
- deduplicates valid records by `order_id` within the current input batch
- writes rejected rows to the quarantine prefix with a `rejection_reason`

The sample data contains a duplicate ID. If a duplicate arrives in a later batch, this basic append pipeline does not perform a cross-batch upsert. Mention that limitation in interviews and explain that Iceberg `MERGE INTO` or a deduplication/merge stage would be a next improvement.

## 5. Evidence to add to GitHub

After you actually deploy and run the project, add screenshots to `docs/screenshots/`:
- Glue job run status: Succeeded
- CloudWatch job log showing input and output counts
- S3 curated prefix showing Parquet files and partitions
- Glue Data Catalog table schema and partitions
- Athena query result for revenue by region

Never upload AWS credentials, account IDs, customer data, or sensitive console details. You can blur account identifiers in screenshots.

## Resume bullet (use only after successful AWS deployment)

**Cloud Data Lake ETL and Analytics Pipeline | AWS Glue, PySpark, S3, Athena, SQL**
- Built a batch ETL pipeline with AWS Glue and PySpark to transform raw CSV sales data into partitioned Parquet datasets on Amazon S3.
- Implemented schema validation, data cleansing, deduplication, quarantine handling, and incremental source processing using Glue job bookmarks.
- Cataloged curated datasets with AWS Glue Data Catalog and queried sales KPIs using Amazon Athena and SQL.

If you have only run the code locally or studied the deployment steps, do not claim that you deployed it on AWS. You can instead label it "AWS Glue pipeline implementation (learning project)" and be transparent about what you executed.

## Cost and cleanup

AWS Glue, S3 storage, Athena scans, and CloudWatch logs may incur charges. Use a small dataset, check current pricing for your Region, and delete the job, crawler, catalog resources, and S3 objects when finished.
=======
# cloud-data-lake-etl-pipeline
>>>>>>> 02fd81dcdea86ad991c39088e15abe7c7a3931dd
