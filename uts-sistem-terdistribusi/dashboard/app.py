import io
import boto3
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Dasbor Analitik UTS", layout="wide")
st.title("Dasbor Penjualan Real-Time (Data Lake Gold Layer)")

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123",
)

if st.button("Refresh Data"):
    st.rerun()

try:
    gold_obj = s3.get_object(Bucket="gold", Key="sales_summary.csv")["Body"].read()
    silver_obj = s3.get_object(Bucket="silver", Key="orders_clean.csv")["Body"].read()

    gold_df = pd.read_csv(io.BytesIO(gold_obj))
    silver_df = pd.read_csv(io.BytesIO(silver_obj))

    col1, col2 = st.columns(2)
    col1.metric("Total Pendapatan (PAID)", f"Rp {gold_df['total_revenue'].sum():,.0f}")
    col2.metric("Total Transaksi Sukses", int(gold_df["total_orders"].sum()))

    st.subheader("Pendapatan per Kategori (Layer Gold)")
    st.bar_chart(gold_df.set_index("category")["total_revenue"])

    st.subheader("Data Transaksi Bersih Terbaru (Layer Silver)")
    st.dataframe(silver_df.tail(15), use_container_width=True)

except Exception:
    st.warning(
        "Data di layer Gold belum tersedia. Buka Airflow (http://localhost:8080) "
        "dan jalankan DAG 'bronze_silver_gold_pipeline' terlebih dahulu."
    )
