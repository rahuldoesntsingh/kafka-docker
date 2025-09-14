# producers/producer.py
import time, random, uuid, json
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer
from datetime import datetime

SCHEMA_PATH = "producers/schemas/order.avsc"
SCHEMA_REGISTRY = "http://localhost:8081"
BOOTSTRAP = "localhost:29092"
TOPIC = "orders"

with open(SCHEMA_PATH) as f:
    value_schema = avro.loads(f.read())


key_schema_str = """
{"namespace": "shopsphere.avro", "type": "record", "name": "OrderKey", "fields":[{"name":"order_id","type":"string"}]}
"""
key_schema = avro.loads(key_schema_str)

producer_config = {
    'bootstrap.servers': BOOTSTRAP,
    'on_delivery': lambda err, msg: print("Delivery error:", err) if err else None,
    'schema.registry.url': SCHEMA_REGISTRY
}

p = AvroProducer(producer_config, default_key_schema=key_schema, default_value_schema=value_schema)

channels = ["WEB", "MOBILE", "POS"]
products = [f"P{i:03d}" for i in range(1, 51)]

def gen_order():
    order_id = str(uuid.uuid4())
    user_id = str(random.randint(1, 2000))
    n_items = random.choices([1,1,2,2,3], weights=[40,30,20,10,5])[0]
    items = []
    total = 0.0
    for _ in range(n_items):
        pid = random.choice(products)
        qty = random.randint(1,3)
        price = round(random.uniform(10.0, 300.0), 2)
        items.append({"product_id": pid, "quantity": qty, "price": price})
        total += qty * price
    created_at = int(datetime.utcnow().timestamp()*1000)
    payload = {
        "order_id": order_id,
        "user_id": user_id,
        "created_at": created_at,
        "items": items,
        "total_amount": total,
        "channel": random.choice(channels),
        "status": "PLACED"
    }
    return order_id, payload

if __name__ == "__main__":
    print("Starting order generator. Ctrl+C to stop.")
    try:
        while True:
            key, val = gen_order()
            p.produce(topic=TOPIC, key={"order_id": key}, value=val)
            p.flush()
            time.sleep(random.uniform(0.02, 1.0))  # change rate for perf testing
    except KeyboardInterrupt:
        print("Stopped.")
