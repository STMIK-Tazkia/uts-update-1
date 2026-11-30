from datetime import datetime, timedelta
import io
import json
import boto3
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator


def get_s3():
    return boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="admin",
        aws_secret_access_key="password123",
    )


def bronze_to_silver():
    s3 = get_s3()
    resp = s3.list_objects_v2(Bucket="bronze", Prefix="orders/")
    if "Contents" not in resp:
        print("Belum ada data di Bronze.")
        return

    records = []
    for obj in resp["Contents"]:
        body = s3.get_object(Bucket="bronze", Key=obj["Key"])["Body"].read()
        records.append(json.loads(body.decode("utf-8")))

    df = pd.DataFrame(records)
    df = df.drop_duplicates(subset=["order_id"])
    df = df[df["amount"] > 0]

    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    s3.put_object(Bucket="silver", Key="orders_clean.csv", Body=csv_buffer.getvalue())
    print(f"Silver diperbarui: {len(df)} baris bersih.")


def silver_to_gold():
    s3 = get_s3()
    try:
        body = s3.get_object(Bucket="silver", Key="orders_clean.csv")["Body"].read()
    except Exception:
        print("File Silver belum tersedia.")
        return

    df = pd.read_csv(io.BytesIO(body))
    paid_df = df[df["status"] == "PAID"]

    gold_df = (
        paid_df.groupby("category", as_index=False)
        .agg(total_orders=("order_id", "count"), total_revenue=("amount", "sum"))
        .sort_values(by="total_revenue", ascending=False)
    )

    csv_buffer = io.StringIO()
    gold_df.to_csv(csv_buffer, index=False)
    s3.put_object(Bucket="gold", Key="sales_summary.csv", Body=csv_buffer.getvalue())
    print("Gold diperbarui.")


with DAG(
    dag_id="bronze_silver_gold_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:
    t1 = PythonOperator(task_id="transform_bronze_to_silver", python_callable=bronze_to_silver)
    t2 = PythonOperator(task_id="aggregate_silver_to_gold", python_callable=silver_to_gold)

    t1 >> t2
