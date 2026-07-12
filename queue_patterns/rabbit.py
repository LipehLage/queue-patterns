"""
Runtime RabbitMQ: topologia e consumo usando o padrão TTL + dead-letter.

Cada fila de espera (shipments.retry.<N>s) não tem consumidor: a mensagem
fica lá até o TTL vencer e o dead-letter exchange devolvê-la à fila de
trabalho. Depois que as tentativas se esgotam, a mensagem vai para a DLQ
(parking lot) para análise humana.
"""

import logging

import pika

from . import core
from .config import DLQ_QUEUE, WORK_QUEUE, amqp_url, retry_delays, retry_queue
from .events import ShipmentEvent
from .idempotency import SeenStore

logger = logging.getLogger(__name__)

ATTEMPT_HEADER = "x-attempt"


def connect() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.URLParameters(amqp_url()))


def declare_topology(channel) -> None:
    channel.queue_declare(queue=WORK_QUEUE, durable=True)
    channel.queue_declare(queue=DLQ_QUEUE, durable=True)
    for delay in retry_delays():
        channel.queue_declare(
            queue=retry_queue(delay),
            durable=True,
            arguments={
                "x-message-ttl": delay * 1000,
                # exchange default ("") roteia pelo nome da fila
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": WORK_QUEUE,
            },
        )


def publish(channel, queue: str, event: ShipmentEvent, attempt: int = 0) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=event.to_json(),
        properties=pika.BasicProperties(
            message_id=event.message_id,
            delivery_mode=pika.DeliveryMode.Persistent,
            headers={ATTEMPT_HEADER: attempt},
        ),
    )


def produce(events: list[ShipmentEvent]) -> None:
    connection = connect()
    channel = connection.channel()
    declare_topology(channel)
    for event in events:
        publish(channel, WORK_QUEUE, event)
        logger.info("publicado %s (%s)", event.order_id, event.message_id)
    connection.close()


def consume(max_messages: int | None = None) -> None:
    """
    Consome a fila de trabalho aplicando a política do core.
    max_messages permite encerrar após N mensagens (útil em testes).
    """
    delays = retry_delays()
    store = SeenStore()
    connection = connect()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    handled = 0

    def on_message(ch, method, properties, body):
        nonlocal handled
        event = ShipmentEvent.from_json(body)
        headers = properties.headers or {}
        attempt = int(headers.get(ATTEMPT_HEADER, 0))

        outcome = core.handle(event, attempt, store, delays)
        if outcome.action == core.RETRY:
            publish(ch, retry_queue(outcome.delay), event, attempt=attempt + 1)
            logger.info(
                "retry %s: tentativa %d falhou, espera de %ds",
                event.order_id, attempt + 1, outcome.delay,
            )
        elif outcome.action == core.DLQ:
            publish(ch, DLQ_QUEUE, event, attempt=attempt)
            logger.warning("dlq %s: tentativas esgotadas", event.order_id)
        elif outcome.action == core.SKIPPED:
            logger.info("dedup %s: duplicata ignorada", event.order_id)
        else:
            logger.info("ok %s processado", event.order_id)

        # publica o desvio antes do ack: se o processo cair no meio, o
        # broker reentrega (at-least-once) e a idempotência segura o efeito
        ch.basic_ack(delivery_tag=method.delivery_tag)

        handled += 1
        if max_messages is not None and handled >= max_messages:
            ch.stop_consuming()

    channel.basic_consume(queue=WORK_QUEUE, on_message_callback=on_message)
    logger.info("consumindo %s (Ctrl+C para sair)", WORK_QUEUE)
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    connection.close()
