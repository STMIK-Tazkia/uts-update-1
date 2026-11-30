import subprocess
import time
import boto3
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import uvicorn

subprocess.Popen(["moto_server", "-H", "0.0.0.0", "-p", "9000"])
time.sleep(2)

s3 = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123",
    region_name="us-east-1",
)

for b in ["bronze", "silver", "gold"]:
    try:
        s3.create_bucket(Bucket=b)
    except Exception:
        pass

app = FastAPI()


@app.get("/", response_class=HTMLResponse)
def index(bucket: str = "bronze", key: str = ""):
    buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    objs = s3.list_objects_v2(Bucket=bucket).get("Contents", [])

    nav = " | ".join(
        f'<a href="/?bucket={b}"><b>[{b.upper()}]</b></a>' if b == bucket else f'<a href="/?bucket={b}">{b}</a>'
        for b in buckets
    )
    rows = "".join(
        f'<li><a href="/?bucket={bucket}&key={o["Key"]}">{o["Key"]}</a> ({o["Size"]} bytes)</li>'
        for o in objs[-30:]
    ) or "<li><i>Belum ada file di bucket ini</i></li>"

    preview = ""
    if key:
        try:
            content = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
            preview = f"<h3>Isi File: {bucket}/{key}</h3><pre style='background:#f4f4f4;padding:12px;border-radius:6px;'>{content}</pre>"
        except Exception as e:
            preview = f"<p>Gagal membaca file: {e}</p>"

    return f"""
    <html><body style="font-family:sans-serif;max-width:900px;margin:30px auto;">
      <h2>Data Lake Storage Explorer (S3 / MinIO Compatible)</h2>
      <p>Pilih Layer Bucket: {nav}</p>
      <hr>
      <h3>Daftar Objek di Bucket <code>{bucket}</code> ({len(objs)} total file)</h3>
      <ul>{rows}</ul>
      {preview}
    </body></html>
    """


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9001)
