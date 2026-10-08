#!/usr/bin/env python3
"""
queue_topology.py
RabbitMQ Exchange, Queues, and Dead Letter Exchange (DLX) Configuration for SplitStream.

Implements Dual-Tier SLA Queuing:
- Exchange: video_transcode_exchange (direct)
- DLX: video_dlx (direct)
- Queues:
  - premium_queue: Bound to routing key 'transcode.premium'
  - free_queue: Bound to routing key 'transcode.free'
  - transcode_dlq: Bound to video_dlx with routing key 'dlq.dead'
"""

import os
import pika

EXCHANGE_NAME = "video_transcode_exchange"
DLX_EXCHANGE = "video_dlx"
DLQ_QUEUE = "transcode_dlq"
DLQ_ROUTING_KEY = "dlq.dead"

PREMIUM_QUEUE = "premium_queue"
PREMIUM_ROUTING_KEY = "transcode.premium"

FREE_QUEUE = "free_queue"
FREE_ROUTING_KEY = "transcode.free"


def get_rabbitmq_connection(host=None, user=None, password=None):
    """Creates a blocking connection to RabbitMQ with credentials."""
    rmq_host = host or os.getenv("RABBITMQ_HOST", "localhost")
    rmq_user = user or os.getenv("RABBITMQ_USER", "myuser")
    rmq_pass = password or os.getenv("RABBITMQ_PASS", "mypass")
    credentials = pika.PlainCredentials(rmq_user, rmq_pass)
    return pika.BlockingConnection(pika.ConnectionParameters(rmq_host, 5672, "/", credentials))


def setup_queue_topology(channel):
    """
    Declares exchanges, dead letter queues, and dual-tier SLA queues with proper bindings.
    Safe to call multiple times (idempotent).
    """
    # 1. Declare Primary Direct Exchange
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type="direct",
        durable=True,
    )

    # 2. Declare Dead Letter Exchange (DLX) & Queue
    channel.exchange_declare(
        exchange=DLX_EXCHANGE,
        exchange_type="direct",
        durable=True,
    )
    channel.queue_declare(
        queue=DLQ_QUEUE,
        durable=True,
    )
    channel.queue_bind(
        queue=DLQ_QUEUE,
        exchange=DLX_EXCHANGE,
        routing_key=DLQ_ROUTING_KEY,
    )

    # Queue arguments configuring DLX forwarding on rejection / expiration
    queue_args = {
        "x-dead-letter-exchange": DLX_EXCHANGE,
        "x-dead-letter-routing-key": DLQ_ROUTING_KEY,
    }

    # 3. Declare Premium Queue (Dedicated On-Demand Pool)
    channel.queue_declare(
        queue=PREMIUM_QUEUE,
        durable=True,
        arguments=queue_args,
    )
    channel.queue_bind(
        queue=PREMIUM_QUEUE,
        exchange=EXCHANGE_NAME,
        routing_key=PREMIUM_ROUTING_KEY,
    )

    # 4. Declare Free / Batch Queue (Transient Spot Pool)
    channel.queue_declare(
        queue=FREE_QUEUE,
        durable=True,
        arguments=queue_args,
    )
    channel.queue_bind(
        queue=FREE_QUEUE,
        exchange=EXCHANGE_NAME,
        routing_key=FREE_ROUTING_KEY,
    )

    return {
        "exchange": EXCHANGE_NAME,
        "dlx": DLX_EXCHANGE,
        "queues": [PREMIUM_QUEUE, FREE_QUEUE, DLQ_QUEUE],
    }


def get_queue_depth(channel, queue_name):
    """Fetches the current message count in a queue."""
    res = channel.queue_declare(queue=queue_name, passive=True)
    return res.method.message_count


if __name__ == "__main__":
    conn = get_rabbitmq_connection()
    ch = conn.channel()
    res = setup_queue_topology(ch)
    print("==================================================")
    print("   SPLITSTREAM RABBITMQ TOPOLOGY INITIALIZED      ")
    print("==================================================")
    print(f" [*] Primary Exchange: {res['exchange']}")
    print(f" [*] DLX Exchange:      {res['dlx']}")
    print(f" [*] Active Queues:     {res['queues']}")
    for q in res["queues"]:
        print(f"     -> {q}: {get_queue_depth(ch, q)} pending messages")
    conn.close()
