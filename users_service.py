from fastapi import FastAPI
from kafka import KafkaProducer, KafkaConsumer
import json

app = FastAPI()

KAFKA = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

users_db = {
    1: {"id": 1, "name": "Alice"},
    2: {"id": 2, "name": "Bob"}
}

def wait_products(user_id):
    consumer = KafkaConsumer(
        "product_responses",
        bootstrap_servers=KAFKA,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest"
    )

    for msg in consumer:
        data = msg.value
        if data["user_id"] == user_id:
            return data["products"]

@app.get("/users/{user_id}")
def get_user(user_id: int):
    user = users_db.get(user_id)
    if not user:
        return {"error": "User not found"}

    producer.send("user_requests", {"user_id": user_id})
    producer.flush()

    products = wait_products(user_id)

    return {**user, "products": products}