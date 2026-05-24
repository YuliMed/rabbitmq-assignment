import pika
import json
from datetime import datetime, timedelta

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="events")

users = ["john", "alice", "bob", "charlie", "diana"]
event_types = ["user_registered", "user_login", "item_purchased", "password_changed", "profile_updated"]

for i in range(10):
    message = {
        "username": users[i % len(users)],
        "event_type": event_types[i % len(event_types)],
        "timestamp": (datetime(2026, 1, 1, 10, 0, 0) + timedelta(minutes=i)).isoformat(),
    }
    channel.basic_publish(exchange="", routing_key="events", body=json.dumps(message))
    print(f"[x] Sent: {message}")

connection.close()
print("\nAll 10 messages sent successfully!")
