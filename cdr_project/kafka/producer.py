"""Publish the generated landing files to Kafka, keyed by subscriber."""
import sys
from pathlib import Path

from kafka import KafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config
import json

producer = KafkaProducer(bootstrap_servers=sys.argv[1] if len(sys.argv) > 1 else "localhost:9092")
sent = 0
for path in sorted(config.LANDING.glob("*.json")):
    for line in path.read_text().splitlines():
        key = json.loads(line)["calling_msisdn"].encode()
        producer.send("telecom.cdr.raw", key=key, value=line.encode())
        sent += 1
    producer.flush()
print(f"sent {sent:,} records")
