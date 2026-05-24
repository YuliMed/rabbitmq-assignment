import pika
import json

connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
channel = connection.channel()

channel.queue_declare(queue="events")


def callback(ch, method, properties, body):
    data = json.loads(body)
    timestamp = data["timestamp"].split("T")[1][:5]
    print(f"User {data['username']} triggered {data['event_type']} at {timestamp}")


channel.basic_consume(queue="events", on_message_callback=callback, auto_ack=True)

print("[*] Waiting for messages. Press CTRL+C to exit.\n")
channel.start_consuming()
