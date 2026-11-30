import asyncio
import json
from datetime import datetime, timezone
import boto3
import nats

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123",
)


async def main():
    for _ in range(20):
        try:
            s3.list_buckets()
            for bucket in ["bronze", "silver", "gold"]:
                try:
                    s3.create_bucket(Bucket=bucket)
                except Exception:
                    pass
            break
        except Exception:
            await asyncio.sleep(2)

    nc = None
    for _ in range(20):
        try:
            nc = await nats.connect("nats://nats:4222")
            print("Terhubung ke NATS & MinIO!")
            break
        except Exception:
            await asyncio.sleep(2)

    async def message_handler(msg):
        raw_data = msg.data.decode("utf-8")
        event = json.loads(raw_data)
        date_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        key = f"orders/{date_prefix}/{event['order_id']}.json"

        s3.put_object(
            Bucket="bronze",
            Key=key,
            Body=raw_data.encode("utf-8"),
            ContentType="application/json",
        )
        print(f"[BRONZE SAVED] {key}")

    await nc.subscribe("orders.created", cb=message_handler)
    while True:
        await asyncio.sleep(1)


if __name__ == "__main__":
    asyncio.run(main())
