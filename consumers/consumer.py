from confluent_kafka.avro import AvroConsumer
import sys

BROKER = "localhost:29092"
SCHEMA_REGISTRY = "http://localhost:8081"
TOPIC = "orders"

def main():
    consumer_config = {
        'bootstrap.servers': BROKER,
        'group.id': 'order_consumers',
        'auto.offset.reset': 'earliest',
        'schema.registry.url': SCHEMA_REGISTRY
    }

    c = AvroConsumer(consumer_config)
    c.subscribe([TOPIC])

    print(f"Consuming messages from topic: {TOPIC}. Ctrl+C to stop.")

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Error: {msg.error()}")
                continue
            
            # key = msg.key()
            # value = msg.value()
            print(f"Received message: {msg.value()}")

    except KeyboardInterrupt:
        pass
    finally:
        c.close()

if __name__ == "__main__":
    main()
