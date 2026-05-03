from kafka import KafkaConsumer, KafkaProducer
import json

KAFKA = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

products_db = {
    1: [{"id": 1, "name": "Book"}, {"id": 2, "name": "Pen"}],
    2: [{"id": 3, "name": "Laptop"}]
}

consumer = KafkaConsumer(
    "user_requests",
    bootstrap_servers=KAFKA,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("Products service listening...")

for msg in consumer:
    user_id = msg.value["user_id"]
    products = products_db.get(user_id, [])

    producer.send("product_responses", {
        "user_id": user_id,
        "products": products
    })
    producer.flush()