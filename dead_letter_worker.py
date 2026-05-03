from kafka import KafkaConsumer, KafkaProducer
import json
import time

KAFKA_BOOTSTRAP = "localhost:9092"
MAX_REPLAY_RETRIES = 2

# Producer (to resend messages)
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Consumer (dead letter queue)
consumer = KafkaConsumer(
    "dead_letter_queue",
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="dead-letter-replayer"
)

def replay(original_topic, raw_payload, retry_count):
    if retry_count >= MAX_REPLAY_RETRIES:
        print(f"❌ Max retries reached for message: {raw_payload}")
        return

    print(f"🔁 Replaying message to {original_topic} (retry {retry_count})")

    producer.send(original_topic, {
        "data": raw_payload,
        "retry_count": retry_count + 1
    })
    producer.flush()


if __name__ == "__main__":
    print("🚀 Dead Letter Worker started...")

    for msg in consumer:
        try:
            dl = msg.value

            original_topic = dl.get("original_topic")
            raw_payload = dl.get("raw_payload")
            retry_count = dl.get("retry_count", 0)

            replay(original_topic, raw_payload, retry_count)

        except Exception as e:
            print("❌ Error processing dead letter:", e)