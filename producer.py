import json
import random
import time
from kafka import KafkaProducer

s="hello"
print(type(s) )

s1=json.dumps(s).encode('utf-8')

prod=KafkaProducer(bootstrap_servers=["localhost:9092"],
              key_serializer= lambda x: str(x).encode('utf-8'),
              value_serializer=lambda x: json.dumps(x).encode('utf-8'))

for i in range(1,201):
    message={"id":i, "data": random.randint(1,200) }
    prod.send("event2", key=i, value=message)
    print("Message send:", message)
    time.sleep(0.5)

prod.flush()
prod.close()