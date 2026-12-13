import os
import time
from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv

load_dotenv()


class KafkaMetrics:

    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "group.id": "fraudshield-telemetry",
            "enable.auto.commit": False
        })

        self.topics = ["upi_txn", "app_event"]
        self.previous_total = None
        self.previous_time = None

    def collect(self):
        metadata = self.consumer.list_topics(timeout=10)

        total = 0
        partition_counts = []

        for topic in self.topics:
            topic_metadata = metadata.topics.get(topic)

            if topic_metadata is None or topic_metadata.error:
                raise RuntimeError(f"Topic unavailable: {topic}")

            partitions = topic_metadata.partitions
            partition_counts.append(len(partitions))

            for partition in partitions:
                low, high = self.consumer.get_watermark_offsets(
                    TopicPartition(topic, partition),
                    timeout=5
                )
                total += high

        now = time.monotonic()
        rate = 0

        if self.previous_total is not None:
            elapsed = now - self.previous_time
            rate = max(0, (total - self.previous_total) / elapsed)

        self.previous_total = total
        self.previous_time = now

        return {
            "kafka_eps": round(rate, 2),
            "partitions": min(partition_counts)
        }

    def close(self):
        self.consumer.close()
