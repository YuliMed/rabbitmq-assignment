import pika
import json
import sys
import time
import os

consumer_id = sys.argv[1] if len(sys.argv) > 1 else "1"

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="events")
channel.basic_qos(prefetch_count=1)


def callback(ch, method, properties, body):
    data = json.loads(body)
    timestamp = data["timestamp"].split("T")[1][:5]
    print(f"[Consumer {consumer_id}] User {data['username']} triggered {data['event_type']} at {timestamp}")
    time.sleep(1)
    ch.basic_ack(delivery_tag=method.delivery_tag)


channel.basic_consume(queue="events", on_message_callback=callback, auto_ack=False)

print(f"[Consumer {consumer_id}] Waiting for messages. PID: {os.getpid()}")
channel.start_consuming()
