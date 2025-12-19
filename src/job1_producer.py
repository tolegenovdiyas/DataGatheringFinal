import json
import requests
from kafka import KafkaProducer
from datetime import datetime

API_URL = "https://api.exchangerate.host/live"
API_KEY = "0788b54d598383c9e59871ff339c5ed5"
KAFKA_TOPIC = "raw_rates"
KAFKA_BROKER = "kafka:9092"


def run():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        api_version_auto_timeout_ms=30000
    )

    response = requests.get(
        API_URL,
        params={"access_key": API_KEY},
        timeout=15
    )
    data = response.json()

    if not data.get("success", True):
        raise Exception(f"API error: {data}")

    base = data.get("source", "EUR")
    quotes = data.get("quotes", {})

    rates = {}
    for pair, rate in quotes.items():
        if pair.startswith(base):
            currency = pair.replace(base, "")
            rates[currency] = rate

    message = {
        "timestamp": datetime.utcnow().isoformat(),
        "base": base,
        "rates": rates
    }

    producer.send(KAFKA_TOPIC, message)
    producer.flush()
    producer.close()

    print("✅ Sent live exchange rates to Kafka")
