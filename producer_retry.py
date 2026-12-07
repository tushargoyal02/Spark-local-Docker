import json
import random
import time
from kafka import KafkaProducer

s="hello"
print(type(s) )

prod=KafkaProducer(bootstrap_servers=["localhost:9092"],
              key_serializer= lambda x: str(x).encode('utf-8'),
              value_serializer=lambda x: json.dumps(x).encode('utf-8'),
              retries=3)

for i in range(500,700):
    order={"order_id":i, "customer": random.randint(1,5), 
           "amount": round( random.uniform(10,500), 2) }
    meta=prod.send("event2", key=order["customer"], value=order)
    print(f"Order send: {i}   ")
    time.sleep(2)


prod.close()