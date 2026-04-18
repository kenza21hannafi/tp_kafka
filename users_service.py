from fastapi import FastAPI
from kafka import KafkaProducer, KafkaConsumer
import json

app = FastAPI()

# Kafka config
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


users_db = {
    1: {"id": 1, "name": "Alice"},
    2: {"id": 2, "name": "Bob"}
}


def consume_product_responses(user_id):
    consumer = KafkaConsumer(
        "product_responses",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="users-service"
    )

    for message in consumer:
        response = message.value
        if response.get("user_id") == user_id:
            return response


@app.get("/users/{user_id}")
def get_user(user_id: int):
    user = users_db.get(user_id)

    if not user:
        return {"error": "User not found"}

    # Send request to Kafka
    producer.send("user_requests", {"user_id": user_id})
    producer.flush()

    # Wait response
    response = consume_product_responses(user_id)

    if response:
        return {**user, "products": response.get("products", [])}

    return {**user, "products": []}