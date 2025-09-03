aws-glue-etl-project/
│── README.md
│── product.csv
│── glue_s3_etl_job.py
│── glue_redshift_etl_job.py
│── architecture.png
 # AWS Glue ETL Project: S3 → Glue → Redshift

## Problem Statement
The goal of this project is to build an end-to-end ETL pipeline using AWS services. The pipeline extracts raw product sales data from Amazon S3, transforms it using AWS Glue (PySpark), and loads the cleaned and aggregated data into Amazon Redshift for analytics.

## Architecture
- Raw CSV data is stored in **Amazon S3**.
- **AWS Glue** ETL job (PySpark) reads the data, applies transformations, and outputs the results.
- Transformed data is written back to **Amazon S3** and also inserted into **Amazon Redshift**.
- Amazon Redshift is used for further querying and analytics.

## Steps
1. Upload the sample dataset (`product.csv`) to an S3 bucket.
2. Create a Glue Crawler to infer schema from the dataset.
3. Create a Glue ETL job (`glue_s3_etl_job.py`) to read and transform the data.
4. Store transformed output back to S3.
5. Create another Glue ETL job (`glue_redshift_etl_job.py`) to load the data into Redshift.
6. Query the Redshift table to verify the results.

Learnings

How to create and configure AWS Glue jobs with PySpark.

Using Crawlers to automatically detect schema.

Writing transformed data back to S3 and into Redshift.

Building an end-to-end ETL pipeline on AWS.