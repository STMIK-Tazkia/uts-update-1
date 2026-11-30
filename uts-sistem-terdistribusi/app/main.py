import asyncio
import json
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import nats
from fastapi import FastAPI
from pydantic import BaseModel

nc = None
CATEGORIES = ["Elektronik", "Pakaian", "Makanan", "Buku", "Olahraga"]
CITIES = ["Jakarta", "Bandung", "Surabaya", "Yogyakarta", "Medan"]


class OrderRequest(BaseModel):
    user_id: str
    category: str
    city: str
    amount: float


async def publish_order(order_data: dict):
    if nc and nc.is_connected:
        payload = json.dumps(order_data).encode("utf-8")
        await nc.publish("orders.created", payload)


async def generate_dummy_orders():
    while True:
        order = {
            "order_id": str(uuid.uuid4())[:8],
            "user_id": f"USR-{random.randint(100, 150)}",
            "category": random.choice(CATEGORIES),
            "city": random.choice(CITIES),
            "amount": round(random.uniform(50000, 1500000), 2),
            "status": random.choice(["PAID", "PAID", "PAID", "CANCELLED"]),
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        await publish_order(order)
        await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc
    for _ in range(15):
        try:
            nc = await nats.connect("nats://nats:4222")
            break
        except Exception:
            await asyncio.sleep(2)
    task = asyncio.create_task(generate_dummy_orders())
    yield
    task.cancel()
    if nc:
        await nc.close()


app = FastAPI(title="Distributed Order Service", lifespan=lifespan)


@app.get("/")
def health():
    return {"status": "running", "service": "order-service"}


@app.post("/orders")
async def create_order(req: OrderRequest):
    order = {
        "order_id": str(uuid.uuid4())[:8],
        "user_id": req.user_id,
        "category": req.category,
        "city": req.city,
        "amount": req.amount,
        "status": "PAID",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    await publish_order(order)
    return {"message": "Event dikirim ke NATS", "data": order}
