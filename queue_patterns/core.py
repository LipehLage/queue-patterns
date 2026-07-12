"""
Núcleo de decisão do consumidor, independente de broker.

Toda a política de resiliência (idempotência, retry com backoff, DLQ)
vive aqui como função pura — o runtime em memória e o runtime RabbitMQ
apenas executam a decisão. É isso que os testes unitários cobrem.
"""

from dataclasses import dataclass

from .events import ShipmentEvent
from .handler import TransientProcessingError, process_shipment
from .idempotency import SeenStore

PROCESSED = "processed"
SKIPPED = "skipped"  # duplicata — já processada antes
RETRY = "retry"
DLQ = "dlq"


@dataclass
class Outcome:
    action: str
    delay: int | None = None  # segundos até a próxima tentativa (só em RETRY)


def handle(
    event: ShipmentEvent,
    attempt: int,
    store: SeenStore,
    delays: list[int],
) -> Outcome:
    """
    Decide o destino de uma entrega:
    - duplicata → SKIPPED (idempotência)
    - sucesso   → PROCESSED (e marca como vista)
    - falha     → RETRY na fila de espera delays[attempt], ou DLQ quando
                  as tentativas se esgotam
    """
    if store.seen(event.message_id):
        return Outcome(SKIPPED)

    try:
        process_shipment(event, attempt)
    except TransientProcessingError:
        if attempt < len(delays):
            return Outcome(RETRY, delay=delays[attempt])
        return Outcome(DLQ)

    store.mark(event.message_id)
    return Outcome(PROCESSED)
