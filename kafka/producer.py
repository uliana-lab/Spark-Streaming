import time
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers="localhost:9092")

for line in open("data/transactions.json"):
    producer.send("transactions", line.strip().encode())  # Kafka stores bytes
    print("Sent:", line.strip())
    time.sleep(0.5)  # slow it down to imitate live data

producer.flush()  # make sure everything is sent