"""Evento de domínio trafegado nas filas."""

import json
import uuid
from dataclasses import asdict, dataclass, field


@dataclass
class ShipmentEvent:
    """
    Evento de embarque. O message_id identifica o evento de forma única
    (base da idempotência); fail_times simula um serviço instável que
    falha nas N primeiras tentativas de processamento.
    """

    order_id: str
    event_type: str = "shipment.created"
    fail_times: int = 0
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str | bytes) -> "ShipmentEvent":
        return cls(**json.loads(raw))
