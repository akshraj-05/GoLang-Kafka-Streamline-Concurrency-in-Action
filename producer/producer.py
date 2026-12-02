from confluent_kafka import Producer
import json
from pathlib import Path

# userData.json sits in the repository root, one level above this folder
DATA_FILE = Path(__file__).resolve().parent.parent / 'userData.json'

with open(DATA_FILE) as f:
    data = json.load(f)

KAFKA_PRODUCER_CONFIGURATION = {
    'bootstrap.servers': 'localhost:9092',
}

# Loop 100 times
for _ in range(20):
    producer = Producer(KAFKA_PRODUCER_CONFIGURATION)

    # Produce values
    for i in data:
        producer.produce(topic="userKafka", value=json.dumps(i))
        producer.flush()

    # Producer finished its work
    print("Iteration done")

# All iterations completed
print("All iterations completed")