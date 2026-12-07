import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092", "localhost:9094", "localhost:9096"],

    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",      # wait until all in-sync brokers have the order
    retries=5,       # retry if a broker is temporarily unavailable
)

order_id = 1
try:
    while True:
        order = {
            "order_id": order_id,
            "customer": f"cust{random.randint(1, 3)}",
            "amount": round(random.uniform(10, 500), 2),
        }
        # .get() waits for Kafka's confirmation, so we know the order is safe
        meta = producer.send("event2", key=order["customer"], value=order).get(timeout=30)
        print(f"order {order_id} saved: partition={meta.partition} offset={meta.offset}")
        order_id += 1
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    producer.close()