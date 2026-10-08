"""
SplitStream Messaging Subsystem.
Defines RabbitMQ dual-tier SLA queues, DLX topologies, and connection abstractions.
"""

from src.messaging.topology import (
    get_rabbitmq_connection,
    setup_queue_topology,
    get_queue_depth,
    EXCHANGE_NAME,
    PREMIUM_QUEUE,
    FREE_QUEUE,
    DLQ_QUEUE,
)
