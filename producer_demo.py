from kafka import KafkaProducer
import time

# Connect to all brokers (Kafka client will manage metadata automatically)
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092", "localhost:9093", "localhost:9094"],
    acks="all",  # Wait for replication to all replicas
    linger_ms=0, # Send immediately (no batching delay)
    retries=5,   # Retry if leader unavailable
    enable_idempotence=True # Ensure no duplicates on retries
)

topic = "demo-topic"


def sync_producer():
    print("=== Sync Producer Demo ===")
    for i in range(5):
        msg = f"Sync message {i}".encode("utf-8")
        # send() + get() = synchronous (blocking)
        metadata = producer.send(topic, msg).get(timeout=10)
        print(f"Sent {msg} to partition {metadata.partition}, offset {metadata.offset}")
        time.sleep(1)


def async_producer():
    print("=== Async Producer Demo ===")

    def callback(record_metadata, exception):
        if exception:
            print("Error:", exception)
        else:
            print(f"Sent async to partition {record_metadata.partition}, offset {record_metadata.offset}")

    for i in range(5):
        msg = f"Async message {i}".encode("utf-8")
        # send() with callback = async (non-blocking)
        producer.send(topic, msg).add_callback(callback).add_errback(callback)
        print(f"Queued {msg} (not waiting for ACK)")
        time.sleep(1)

    # Wait for background thread to finish sending
    producer.flush()


if __name__ == "__main__":
    print("\n---- Running Sync Producer ----\n")
    sync_producer()

    print("\n---- Running Async Producer ----\n")
    async_producer()

    producer.close()
