"""
Teste de integração contra um RabbitMQ real (service container no CI).

Roda apenas quando AMQP_URL está definida; use RETRY_DELAYS curtos
(ex.: "1,1") para o fluxo completo caber em poucos segundos.
"""

import os

import pytest

pytestmark = pytest.mark.skipif(
    not os.environ.get("AMQP_URL"), reason="AMQP_URL não definida"
)


def test_fluxo_completo_com_rabbitmq_real():
    from queue_patterns.config import DLQ_QUEUE
    from queue_patterns.events import ShipmentEvent
    from queue_patterns.rabbit import connect, consume, declare_topology, produce

    ok_event = ShipmentEvent(order_id="PED-OK", fail_times=0)
    flaky_event = ShipmentEvent(order_id="PED-FLAKY", fail_times=1)
    doomed_event = ShipmentEvent(order_id="PED-DOOMED", fail_times=99)

    produce([ok_event, flaky_event, doomed_event])

    # entregas: ok=1, flaky=2 (1 falha + 1 sucesso), doomed=1+len(delays)
    delays = [int(x) for x in os.environ.get("RETRY_DELAYS", "1,1").split(",")]
    expected = 1 + 2 + 1 + len(delays)
    consume(max_messages=expected)

    connection = connect()
    channel = connection.channel()
    declare_topology(channel)
    dlq = channel.queue_declare(queue=DLQ_QUEUE, passive=True)
    assert dlq.method.message_count == 1

    method, _, body = channel.basic_get(queue=DLQ_QUEUE, auto_ack=True)
    assert method is not None
    assert ShipmentEvent.from_json(body).order_id == "PED-DOOMED"
    connection.close()
