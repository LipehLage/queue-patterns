"""Handler de negócio — simula um serviço downstream instável."""

from .events import ShipmentEvent


class TransientProcessingError(Exception):
    """Falha transitória (timeout, indisponibilidade) que merece retry."""


def process_shipment(event: ShipmentEvent, attempt: int) -> str:
    """
    Processa o embarque. Falha enquanto attempt < fail_times, simulando
    um downstream que se recupera depois de algumas tentativas — ou que
    nunca se recupera (fail_times alto → mensagem termina na DLQ).
    """
    if attempt < event.fail_times:
        raise TransientProcessingError(
            f"downstream indisponível para o pedido {event.order_id} "
            f"(tentativa {attempt + 1})"
        )
    return f"pedido {event.order_id} processado"
