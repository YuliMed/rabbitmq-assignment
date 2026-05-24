# RabbitMQ Producer, Consumer & Queue System

A complete messaging system using RabbitMQ where a Producer sends messages, RabbitMQ acts as the message broker, and a Consumer processes messages.

## System Architecture

```
Producer (Python)
      |
      v
RabbitMQ Queue (Docker)
      |
      v
Consumer (Python)
```

## Setup & Running

### Prerequisites
- Docker & Docker Compose
- Python 3
- `pika` library (`pip install pika`)

### 1. Start RabbitMQ
```bash
docker compose up -d
```
Dashboard: http://localhost:15672 (login: `guest` / `guest`)

### 2. Run Producer (sends 10 messages)
```bash
python3 producer.py
```

### 3. Run Consumer (listens and processes messages)
```bash
python3 consumer.py
```

### 4. Send message via curl
```bash
curl -u guest:guest \
  -H "content-type:application/json" \
  -X POST \
  -d '{
    "properties": {},
    "routing_key": "events",
    "payload": "{\"username\": \"curl_user\", \"event_type\": \"curl_test\", \"timestamp\": \"2026-05-24T21:30:00\"}",
    "payload_encoding": "string"
  }' \
  http://localhost:15672/api/exchanges/%2F/amq.default/publish
```

### 5. Bonus: 3 Competing Consumers
```bash
python3 bonus_experiment.py
```

---

## Files

| File | Description |
|------|-------------|
| `docker-compose.yml` | RabbitMQ container with management dashboard |
| `producer.py` | Sends 10 JSON messages to the `events` queue |
| `consumer.py` | Listens on `events` queue and prints messages |
| `consumer_multi.py` | Single consumer with ID, delay, and manual ack |
| `bonus_experiment.py` | Full bonus experiment: 3 consumers, load distribution |

---

## Experiment Observations

### Producer runs alone (no consumer)

| Metric | Value |
|--------|-------|
| Ready messages | 10 |
| Unacked messages | 0 |
| Consumers | 0 |

**What happens:** Messages are stored in the `events` queue. They stay there indefinitely until a consumer connects. This is the key benefit of a message broker — the producer and consumer don't need to be running at the same time.

### Consumer runs alone (no messages)

The consumer starts and prints "Waiting for messages" — it sits idle with an open connection, polling the queue. No CPU is wasted; it's an event-driven blocking wait.

### Both run together

Messages are produced and consumed almost instantly. The queue stays near-empty because the consumer drains messages as fast as they arrive. In the dashboard you'd see brief spikes in the message rate charts.

### Ready vs Unacked messages

- **Ready**: Messages sitting in the queue waiting to be delivered to a consumer.
- **Unacked (Unacknowledged)**: Messages that have been delivered to a consumer but NOT yet acknowledged. With `auto_ack=True`, this is always 0 because messages are acked on delivery. With manual ack (`auto_ack=False`), messages stay "unacked" until the consumer explicitly calls `basic_ack()`.

### Bonus: 3 Competing Consumers

```
Consumer 1 processed 3 messages
Consumer 2 processed 4 messages
Consumer 3 processed 3 messages
Total: 10 messages distributed across 3 consumers
```

RabbitMQ distributed messages round-robin across the 3 consumers. With `prefetch_count=1`, each consumer only gets 1 message at a time, ensuring fair distribution even when processing times vary.

---

## Theory Questions & Answers

### Part A — Concepts

**What is the role of a message broker?**
A message broker is middleware that sits between producers and consumers, receiving messages from producers, storing them in queues, and delivering them to consumers. It decouples the sender from the receiver — they don't need to know about each other or even be running at the same time. The broker handles routing, queuing, delivery guarantees, and load balancing.

**Why is RabbitMQ considered asynchronous communication?**
Because the producer sends a message and immediately continues without waiting for the consumer to process it. There is no request-response cycle. The producer doesn't block or wait for a reply — it fires the message into the queue and moves on. The consumer processes messages at its own pace, potentially much later.

**What is the difference between a producer and a consumer?**
- **Producer**: Creates and sends messages to a queue. It knows what data to publish but doesn't care who processes it.
- **Consumer**: Subscribes to a queue and processes messages as they arrive. It doesn't care who sent the message.

**What happens if no consumer is running?**
Messages accumulate in the queue. They are stored safely by RabbitMQ until a consumer connects and starts consuming them. No messages are lost (assuming the queue is durable or RabbitMQ doesn't restart for non-durable queues).

**Why do we use queues instead of direct API calls?**
- **Decoupling**: Producer and consumer can be deployed, scaled, and restarted independently.
- **Resilience**: If the consumer is down, messages wait in the queue instead of being lost.
- **Load leveling**: Queues absorb traffic spikes — the consumer processes at a steady rate.
- **Scalability**: You can add more consumers to handle higher load (horizontal scaling).
- **Retry**: Failed messages can be requeued or sent to dead-letter queues.

### Part B — RabbitMQ Behavior

**What happens when multiple consumers are connected to the same queue?**
RabbitMQ distributes messages across consumers using round-robin dispatch. Each message goes to exactly one consumer. This is the "competing consumers" pattern.

**Does RabbitMQ send the same message to all consumers? Why?**
No. In a queue, each message goes to exactly one consumer. This is by design — queues implement point-to-point messaging. If you want the same message to go to multiple consumers, you use a **fanout exchange** which copies the message to multiple queues, each with its own consumer.

**What is "competing consumers"?**
A pattern where multiple consumers are attached to the same queue and compete for messages. RabbitMQ dispatches each message to only one consumer. This allows horizontal scaling — adding more consumers increases throughput. With `prefetch_count=1`, RabbitMQ uses fair dispatch, sending the next message to whichever consumer is free rather than strict round-robin.

**What is the benefit of horizontal scaling in queues?**
You can add more consumers to process messages faster without changing the producer or the queue. If one consumer processes 10 messages/second, three consumers can process ~30 messages/second. This scales linearly and requires no code changes — just start more consumer instances.

### Part C — Practical Understanding

**What did you observe in the RabbitMQ dashboard when:**

- **Producer runs alone**: Queue grows to 10 "Ready" messages. No consumers connected. Messages stay in queue.
- **Consumer runs alone**: Consumer count is 1 but queue is empty. Consumer is idle, waiting.
- **Both run together**: Messages flow through quickly. Queue stays near zero. Message rate charts show publish and deliver rates matching.

**Difference between Ready and Unacked messages:**

- **Ready**: Messages in the queue waiting for delivery. No consumer has received them yet.
- **Unacked**: Messages delivered to a consumer but not yet acknowledged. The consumer is still processing them. If the consumer disconnects without acking, RabbitMQ requeues these messages.

### Part D — Reflection

**Two real-world systems that use queue messaging:**

1. **E-commerce order processing**: When a customer places an order, a message is published to a queue. Separate services pick up the message to process payment, update inventory, send confirmation emails, and notify the warehouse — all asynchronously.

2. **Video processing pipelines (YouTube, TikTok)**: When a user uploads a video, a message enters a queue. Worker services pick it up to transcode into multiple resolutions, generate thumbnails, run content moderation, and update the database — all in parallel via competing consumers.

**When would you choose RabbitMQ over direct HTTP calls?**

- When the receiving service might be temporarily unavailable (messages survive in the queue).
- When you need to handle traffic spikes without overwhelming downstream services.
- When processing is slow or resource-intensive (e.g., video encoding, email sending, PDF generation) and you want to process asynchronously.
- When you need to fan out one event to multiple independent services.
- When you want to scale consumers independently of producers.

---

## Cleanup

```bash
docker compose down
```
