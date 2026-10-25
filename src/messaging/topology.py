"""
SplitStream RabbitMQ Topology & Dual-Tier SLA Configuration.

Configures:
- Exchange: video_transcode_exchange (direct)
- DLX: video_dlx (direct)
- Queues:
  - premium_queue: Bound to routing key 'transcode.premium'
  - free_queue: Bound to routing key 'transcode.free'
  - transcode_dlq: Bound to video_dlx with routing key 'dlq.dead'
"""

import os
import pika

from src.core.config import (
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    RABBITMQ_PASS,
    EXCHANGE_NAME,
    DLX_EXCHANGE,
    DLQ_QUEUE,
    DLQ_ROUTING_KEY,
    PREMIUM_QUEUE,
    PREMIUM_ROUTING_KEY,
    FREE_QUEUE,
    FREE_ROUTING_KEY,
)


def get_rabbitmq_connection(host=None, port=None, user=None, password=None) -> pika.BlockingConnection:
    """Creates a blocking connection to RabbitMQ with credentials."""
    rmq_host = host or RABBITMQ_HOST
    rmq_port = port or RABBITMQ_PORT
    rmq_user = user or RABBITMQ_USER
    rmq_pass = password or RABBITMQ_PASS
    credentials = pika.PlainCredentials(rmq_user, rmq_pass)
    return pika.BlockingConnection(pika.ConnectionParameters(rmq_host, rmq_port, "/", credentials))


def setup_queue_topology(channel: pika.adapters.blocking_connection.BlockingChannel = None) -> dict:
    """
    Declares exchanges, dead letter queues, and dual-tier SLA queues with proper bindings.
    Safe to call multiple times (idempotent).
    """
    conn_to_close = None
    if channel is None:
        conn_to_close = get_rabbitmq_connection()
        channel = conn_to_close.channel()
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

    if conn_to_close:
        try:
            conn_to_close.close()
        except Exception:
            pass

    return {
        "exchange": EXCHANGE_NAME,
        "dlx": DLX_EXCHANGE,
        "queues": [PREMIUM_QUEUE, FREE_QUEUE, DLQ_QUEUE],
    }


def get_queue_depth(channel, queue_name: str) -> int:
    """Fetches the current pending message count in a queue."""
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
