from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
import os
import requests
import psycopg2
import pandas as pd
from io import StringIO
import boto3

default_args = {
    "owner": "data-engineer",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ecommerce_etl_pipeline",
    default_args=default_args,
    description="E-commerce ETL pipeline with Airflow + dbt",
    schedule_interval="@daily",
    start_date=datetime(2026, 2, 1),
    catchup=False,
    tags=["etl", "ecommerce"],
) as dag:

    SOURCE_DB_HOST = os.getenv("SOURCE_DB_HOST", "source_db")
    SOURCE_DB_PORT = int(os.getenv("SOURCE_DB_PORT", "5432"))
    SOURCE_DB_USER = os.getenv("SOURCE_DB_USER", "user")
    SOURCE_DB_PASSWORD = os.getenv("SOURCE_DB_PASSWORD", "password")
    SOURCE_DB_NAME = os.getenv("SOURCE_DB_NAME", "source_data")

    DWH_HOST = os.getenv("DWH_HOST", "data_warehouse")
    DWH_PORT = int(os.getenv("DWH_PORT", "5432"))
    DWH_USER = os.getenv("DWH_USER", "user")
    DWH_PASSWORD = os.getenv("DWH_PASSWORD", "password")
    DWH_NAME = os.getenv("DWH_NAME", "dwh")

    MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
    MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_BUCKET = os.getenv("MINIO_BUCKET", "raw-data")

    def get_conn(host, port, dbname, user, password):
        return psycopg2.connect(
            host=host, port=port, dbname=dbname, user=user, password=password
        )

    @task
    def ensure_staging_schema():
        conn = get_conn(DWH_HOST, DWH_PORT, DWH_NAME, DWH_USER, DWH_PASSWORD)
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("CREATE SCHEMA IF NOT EXISTS staging;")
        cur.close()
        conn.close()

    @task
    def extract_users():
        src_conn = get_conn(
            SOURCE_DB_HOST, SOURCE_DB_PORT, SOURCE_DB_NAME, SOURCE_DB_USER, SOURCE_DB_PASSWORD
        )
        df = pd.read_sql("SELECT * FROM users", src_conn)
        src_conn.close()

        dwh_conn = get_conn(DWH_HOST, DWH_PORT, DWH_NAME, DWH_USER, DWH_PASSWORD)
        cur = dwh_conn.cursor()
        cur.execute(
            """
            DROP TABLE IF EXISTS staging.users;
            CREATE TABLE staging.users (
                user_id INT,
                created_at TIMESTAMP,
                email VARCHAR(255)
            );
            """
        )
        dwh_conn.commit()

        # Insert via COPY for idempotency
        buffer = StringIO()
        df.to_csv(buffer, index=False, header=False)
        buffer.seek(0)
        cur.copy_from(buffer, "staging.users", sep=",")
        dwh_conn.commit()
        cur.close()
        dwh_conn.close()

    @task
    def extract_products():
        src_conn = get_conn(
            SOURCE_DB_HOST, SOURCE_DB_PORT, SOURCE_DB_NAME, SOURCE_DB_USER, SOURCE_DB_PASSWORD
        )
        df = pd.read_sql("SELECT * FROM products", src_conn)
        src_conn.close()

        dwh_conn = get_conn(DWH_HOST, DWH_PORT, DWH_NAME, DWH_USER, DWH_PASSWORD)
        cur = dwh_conn.cursor()
        cur.execute(
            """
            DROP TABLE IF EXISTS staging.products;
            CREATE TABLE staging.products (
                product_id INT,
                name VARCHAR(255),
                price NUMERIC(10,2)
            );
            """
        )
        dwh_conn.commit()

        buffer = StringIO()
        df.to_csv(buffer, index=False, header=False)
        buffer.seek(0)
        cur.copy_from(buffer, "staging.products", sep=",")
        dwh_conn.commit()
        cur.close()
        dwh_conn.close()

    @task
    def extract_inventory():
        s3 = boto3.client(
            "s3",
            endpoint_url=f"http://{MINIO_ENDPOINT}",
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
        )
        obj = s3.get_object(Bucket=MINIO_BUCKET, Key="inventory.csv")
        df = pd.read_csv(StringIO(obj["Body"].read().decode("utf-8")))

        dwh_conn = get_conn(DWH_HOST, DWH_PORT, DWH_NAME, DWH_USER, DWH_PASSWORD)
        cur = dwh_conn.cursor()
        cur.execute(
            """
            DROP TABLE IF EXISTS staging.inventory;
            CREATE TABLE staging.inventory (
                product_id INT,
                stock_quantity INT,
                updated_at TIMESTAMP
            );
            """
        )
        dwh_conn.commit()

        buffer = StringIO()
        df.to_csv(buffer, index=False, header=False)
        buffer.seek(0)
        cur.copy_from(buffer, "staging.inventory", sep=",")
        dwh_conn.commit()
        cur.close()
        dwh_conn.close()

    @task
    def extract_orders():
        all_orders = []
        page = 1
        while True:
            resp = requests.get(f"http://mock_api:8000/orders?page={page}")
            resp.raise_for_status()
            data = resp.json()
            if not data:
                break
            all_orders.extend(data)
            page += 1

        if not all_orders:
            return

        df = pd.DataFrame(all_orders)

        dwh_conn = get_conn(DWH_HOST, DWH_PORT, DWH_NAME, DWH_USER, DWH_PASSWORD)
        cur = dwh_conn.cursor()
        cur.execute(
            """
            DROP TABLE IF EXISTS staging.orders;
            CREATE TABLE staging.orders (
                order_id INT,
                user_id INT,
                product_id INT,
                order_date DATE,
                amount NUMERIC(10,2)
            );
            """
        )
        dwh_conn.commit()

        buffer = StringIO()
        df.to_csv(buffer, index=False, header=False)
        buffer.seek(0)
        cur.copy_from(buffer, "staging.orders", sep=",")
        dwh_conn.commit()
        cur.close()
        dwh_conn.close()

    with TaskGroup(group_id="extract", tooltip="Extract from all sources") as extract_group:
        ensure = ensure_staging_schema()
        u = extract_users()
        p = extract_products()
        i = extract_inventory()
        o = extract_orders()
        ensure >> [u, p, i, o]

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt run --profiles-dir /opt/airflow/dbt_project --project-dir /opt/airflow/dbt_project"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "cd /opt/airflow/dbt_project && "
            "dbt test --profiles-dir /opt/airflow/dbt_project --project-dir /opt/airflow/dbt_project"
        ),
    )

    extract_group >> dbt_run >> dbt_test
