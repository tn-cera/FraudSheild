import json
from confluent_kafka import Producer
from config.settings import settings


class KafkaProducer:

    def __init__(self):
        self.producer = Producer({
            "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "fraudshield-simulator",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "compression.type": "lz4"
        })

        self.delivered = 0
        self.failed = 0

    def delivery_report(self, err, msg):
        if err is not None:
            self.failed += 1
        else:
            self.delivered += 1

    def send(self, topic, key, event):
        payload = json.dumps(event).encode("utf-8")

        while True:
            try:
                self.producer.produce(
                    topic=topic,
                    key=str(key),
                    value=payload,
                    callback=self.delivery_report
                )
                break

            except BufferError:
                self.producer.poll(0.1)

        self.producer.poll(0)

    def close(self):
        return self.producer.flush(10)
