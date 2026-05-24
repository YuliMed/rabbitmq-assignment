import pika
import json
import time
import threading
from datetime import datetime, timedelta

results = []
lock = threading.Lock()


def consumer_worker(consumer_id):
    """Each consumer runs in its own thread with its own connection."""
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    channel = connection.channel()
    channel.queue_declare(queue="events")
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        data = json.loads(body)
        timestamp = data["timestamp"].split("T")[1][:5]
        msg = f"[Consumer {consumer_id}] User {data['username']} triggered {data['event_type']} at {timestamp}"
        with lock:
            results.append(msg)
            print(msg)
        time.sleep(1)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue="events", on_message_callback=callback, auto_ack=False)
    print(f"[Consumer {consumer_id}] Started and waiting for messages...")
    channel.start_consuming()


# Delete old queue
try:
    conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    ch = conn.channel()
    ch.queue_delete(queue="events")
    conn.close()
except Exception:
    pass

print("=" * 55)
print("  BONUS: 3 Competing Consumers with Processing Delay")
print("=" * 55)
print()

# Start 3 consumer threads
threads = []
for i in range(1, 4):
    t = threading.Thread(target=consumer_worker, args=(i,), daemon=True)
    t.start()
    threads.append(t)

time.sleep(2)

# Produce 10 messages
print("\n--- Producing 10 messages ---")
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

connection.close()
print("All 10 messages sent!\n")
print("--- Messages being consumed (1s delay each) ---")

time.sleep(12)

print("\n--- Summary ---")
counts = {}
for r in results:
    cid = r.split("]")[0].split(" ")[-1]
    counts[cid] = counts.get(cid, 0) + 1

for cid in sorted(counts):
    print(f"  Consumer {cid} processed {counts[cid]} messages")

print(f"\n  Total: {sum(counts.values())} messages distributed across {len(counts)} consumers")
print("  This is the 'competing consumers' pattern — round-robin distribution!")
