from kafka import KafkaConsumer, KafkaProducer
import json

# Kafka config
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


products_db = {
    1: [{"id": 1, "name": "Book"}, {"id": 2, "name": "Pen"}],
    2: [{"id": 3, "name": "Laptop"}]
}


def process_requests():
    consumer = KafkaConsumer(
        "user_requests",
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="products-service"
    )

    for message in consumer:
        data = message.value
        user_id = data.get("user_id")

        products = products_db.get(user_id, [])

        producer.send(
            "product_responses",
            {
                "user_id": user_id,
                "products": products
            }
        )

        producer.flush()


if __name__ == "__main__":
    process_requests()