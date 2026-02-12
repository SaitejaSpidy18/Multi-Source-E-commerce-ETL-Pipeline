1. Project Title
Multi-Source E-commerce ETL Pipeline (Airflow + dbt + Docker)

2. Overview
This project implements a containerized ETL pipeline for e-commerce data using Apache Airflow, dbt, PostgreSQL, and MinIO.

The pipeline extracts data from multiple sources, stages it in a data warehouse, applies dbt transformations, and runs data quality tests.

It is designed to mirror real-world data engineering scenarios, including incremental loads, idempotent runs, and data modeling with dimensions and facts.

3. Architecture
Airflow orchestrates the ETL workflow as a DAG named ecommerce_etl_pipeline.

source_db (PostgreSQL) stores raw operational tables: users and products.

mock_api (FastAPI) exposes a paginated /orders endpoint returning JSON order data.

MinIO acts as S3-compatible object storage and hosts inventory.csv inside a bucket.

data_warehouse (PostgreSQL) serves as the analytics warehouse with staging and public schemas.

dbt transforms staged data into a star schema: dim_users, dim_products, and fct_orders (incremental).

4. Technologies and Services
Apache Airflow: Workflow orchestration and scheduling.

PostgreSQL: Source OLTP-style database and target data warehouse.

FastAPI: Mock REST API for orders data with pagination.

MinIO: Local S3-compatible object storage.

dbt Core: SQL-based transformations, tests, and documentation.

Docker Compose: Container orchestration for the full local stack.

5. Repository Structure
docker-compose.yml defines all containers (Airflow, Postgres, MinIO, mock API).

.env.example documents required environment variables.

seeds/source_db/init.sql creates and seeds users and products.

seeds/s3_data/inventory.csv contains inventory seed data for MinIO.

mock_api/ contains the FastAPI application and Dockerfile for /orders.

dags/ecommerce_etl_pipeline.py defines the main Airflow DAG.

dbt_project/ contains dbt configuration and models for the warehouse.

README.md (this file) documents architecture and run instructions.

6. Prerequisites
Docker and Docker Compose installed on your machine.

Git installed if you want to clone and version-control the project.

Basic familiarity with PostgreSQL, Airflow, and dbt concepts.

Enough system resources to run multiple containers (Airflow, Postgres, MinIO, mock API).

7. Setup and Configuration
Clone or create the project repository so that docker-compose.yml is at the root.

Copy the environment example to an actual .env file:

cp .env.example .env

Adjust values in .env only if you changed:

Database usernames or passwords.

Hostnames or ports in docker-compose.yml.

MinIO access key, secret key, or bucket name.

Ensure the directory structure matches:

seeds/source_db/init.sql

seeds/s3_data/inventory.csv

mock_api/app.py, mock_api/Dockerfile, mock_api/requirements.txt

dags/ecommerce_etl_pipeline.py

dbt_project/... files

8. Running the Stack
From the repository root, start all services:

docker-compose up -d

Check container status:

docker-compose ps

Wait until the following services are up and healthy:

airflow_webserver

airflow_scheduler

airflow_metadata_db (Airflow Postgres)

source_db

data_warehouse

mock_api

minio

If Airflow user is not yet created, run (inside project root):

docker-compose run --rm airflow-webserver airflow users create --username airflow --firstname airflow --lastname airflow --role Admin --email airflow@example.com --password airflow

9. Accessing the Interfaces
Airflow Web UI:

URL: http://localhost:8080

Login: username airflow, password airflow (or what you configured).

MinIO Console:

URL: http://localhost:9001

Login: minioadmin

Password: minioadmin

Mock API:

Health: http://localhost:8000/health

Orders page 1: http://localhost:8000/orders?page=1

Orders page 2+: http://localhost:8000/orders?page=2

10. Data Sources and Seeding
Source PostgreSQL (source_db):

Database: source_data

Tables:

users(user_id, created_at, email)

products(product_id, name, price)

Seeded via seeds/source_db/init.sql mounted into the container.

MinIO (S3-like):

Bucket: raw-data (via volume mount in docker-compose.yml).

File: inventory.csv with product_id, stock_quantity, updated_at.

Mock API:

Endpoint: GET /orders?page=<page_number>

Returns a JSON array of orders for valid pages.

Returns an empty array [] when the page is out of range.

11. Airflow DAG: ecommerce_etl_pipeline
DAG ID: ecommerce_etl_pipeline.

Schedule: @daily (once per day).

Catchup: disabled (only runs for future executions).

Main steps:

Extract task group extract (parallel subtasks).

dbt run task dbt_run.

dbt test task dbt_test.

12. Extract Phase (staging schema)
ensure_staging_schema:

Creates schema staging in data_warehouse if it does not exist.

extract_users:

Reads from source_db.users.

Loads into data_warehouse.staging.users.

extract_products:

Reads from source_db.products.

Loads into data_warehouse.staging.products.

extract_inventory:

Reads inventory.csv from MinIO.

Loads into data_warehouse.staging.inventory.

extract_orders:

Calls mock_api /orders with paging until an empty array is returned.

Loads into data_warehouse.staging.orders.

13. Transform Phase (dbt run)
Location of dbt project:

Mounted at /opt/airflow/dbt_project in Airflow containers.

dbt_run task:

Changes directory into /opt/airflow/dbt_project.

Executes dbt run with the local profiles.yml and dbt_project.yml.

dbt models created in the public schema:

dim_users

dim_products

fct_orders (incremental).

14. dbt Models and Schema
dim_users:

Selects from staging.users.

Exposes user_id, created_at, and email.

dim_products:

Joins staging.products and staging.inventory on product_id.

Exposes product attributes and inventory status.

fct_orders (incremental):

Selects from staging.orders.

Materialized as incremental.

Uses order_id as the unique key.

On incremental runs, filters to only load orders with order_date greater than or equal to the current max order_date in the target table.

15. Data Quality (dbt test)
dbt_test task:

Runs dbt test after a successful dbt_run.

Tests defined in dbt_project/models/schema.yml:

dim_users.user_id:

unique

not_null

dim_products.product_id:

unique

not_null

Additional not_null tests on key columns like fct_orders.user_id and fct_orders.product_id.

16. Validating the Pipeline
After triggering the DAG in Airflow, connect to data_warehouse:

docker exec -it data_warehouse psql -U user -d dwh

Validate staging:

\dt staging.*

SELECT COUNT(*) FROM staging.users;

SELECT COUNT(*) FROM staging.products;

SELECT COUNT(*) FROM staging.inventory;

SELECT COUNT(*) FROM staging.orders;

Validate final models:

\dt public.*

SELECT COUNT(*) FROM public.dim_users;

SELECT COUNT(*) FROM public.dim_products;

SELECT COUNT(*) FROM public.fct_orders;

17. Testing Incremental Behavior
Record current row count:

SELECT COUNT(*) FROM public.fct_orders;

Add new orders to ORDERS_DATA in mock_api/app.py.

Rebuild and restart the mock API:

docker-compose build mock_api

docker-compose up -d mock_api

Trigger the DAG again in the Airflow UI.

Check public.fct_orders row count:

It should increase exactly by the number of new orders.

Trigger the DAG once more without changing the data:

Row count should remain unchanged, proving idempotent incremental loading.

18. Running dbt Manually (Optional)
Open a shell in the Airflow webserver container:

docker exec -it airflow_webserver bash

Navigate to the dbt project:

cd /opt/airflow/dbt_project

Run diagnostics:

dbt debug

Run transformations:

dbt run

Run tests:

dbt test

19. Development and Submission Notes
The pipeline is designed to be idempotent at the staging layer by recreating staging tables each run.

Incremental logic in fct_orders avoids full rebuilds and processes only new data.

Connection details and credentials are controlled via environment variables and .env.example, not hard-coded into the DAG.

For submission:

Ensure docker-compose.yml is at the repository root.

Ensure .env.example documents all required variables with placeholders.

Ensure README.md clearly explains setup, architecture, and how to run the pipeline.

Avoid committing real secrets or local-only configuration files.