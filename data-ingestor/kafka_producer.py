# kafka_producer.py

import os
import json
import logging
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class AIOKafkaProducer:
    _instance = None
    _producer = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(AIOKafkaProducer, cls).__new__(cls)
            bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
            cls._producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(','),
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='1', # Acknowledge after leader has written
                retries=3
            )
            logging.info(f"KafkaProducer initialized with servers: {bootstrap_servers}")
        return cls._instance

    def send(self, topic, value):
        try:
            future = self._producer.send(topic, value=value)
            # Block for 'successful' completion
            record_metadata = future.get(timeout=10)
            logging.info(f"Message sent to {record_metadata.topic} partition {record_metadata.partition}")
            return True
        except KafkaError as e:
            logging.error(f"Failed to send message to Kafka: {e}")
            return False

    def close(self):
        if self._producer:
            self._producer.flush()
            self._producer.close()
            logging.info("KafkaProducer closed.")

# Instantiate the singleton
kafka_producer = AIOKafkaProducer()