# STEDI Human Balance Analytics: Lakehouse on AWS

A data lakehouse for the STEDI Step Trainer team, built with AWS Glue (PySpark), Amazon S3, and Amazon Athena.
Only customers who agreed to share their data for research are carried into the trusted and curated zones.

## Pipeline

| Zone | Table | Built by | Rows |
|---|---|---|---|
| Landing | customer_landing | sql/customer_landing.sql | 956 |
| Landing | accelerometer_landing | sql/accelerometer_landing.sql | 81,273 |
| Landing | step_trainer_landing | sql/step_trainer_landing.sql | 28,680 |
| Trusted | customer_trusted | glue_jobs/customer_landing_to_trusted.py | 482 |
| Trusted | accelerometer_trusted | glue_jobs/accelerometer_landing_to_trusted.py | 40,981 |
| Curated | customer_curated | glue_jobs/customer_trusted_to_curated.py | 482 |
| Trusted | step_trainer_trusted | glue_jobs/step_trainer_trusted.py | 14,460 |
| Curated | machine_learning_curated | glue_jobs/machine_learning_curated.py | 43,681 |

## Job logic

1. **customer_landing_to_trusted**: reads the customer landing zone from S3 and keeps rows whose `shareWithResearchAsOfDate` is not null.
2. **accelerometer_landing_to_trusted**: inner joins accelerometer landing with `customer_trusted` on email and keeps only the accelerometer columns.
3. **customer_trusted_to_curated**: inner joins `customer_trusted` with `accelerometer_trusted` on email, keeps only customer columns, and removes duplicates.
4. **step_trainer_trusted**: inner joins step trainer landing with `customer_curated` on serial number (SELECT DISTINCT).
5. **machine_learning_curated**: inner joins `step_trainer_trusted` with `accelerometer_trusted` on sensor reading time = timestamp. The customer email is left out of the output.

Every job writes with `enableUpdateCatalog=True` and `updateBehavior="UPDATE_IN_DATABASE"`, so the Glue table schema is created and updated on each run.
All transforms use Spark SQL (Transform - SQL Query) instead of Join, Filter, or Drop Fields nodes. Later jobs read earlier results through the Data Catalog, which returns complete data.

## Repository layout

- `sql/` - Athena DDL for the three landing tables
- `glue_jobs/` - the five Glue (PySpark) job scripts
- `athena_queries/verification_queries.sql` - queries used for the row-count checks
- `screenshots/` - Athena screenshots of each table and its row count

Replace `YOUR-BUCKET` in the scripts with the S3 bucket name before running.
# stedi-lakehouse
