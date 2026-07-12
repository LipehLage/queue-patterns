"""
Consumidor idempotente: em entrega at-least-once, a mesma mensagem pode
chegar mais de uma vez — o dedup por message_id garante efeito único.

Em produção este estado viveria em Redis ou numa tabela com chave única;
aqui um set em memória basta para demonstrar o padrão.
"""


class SeenStore:
    def __init__(self) -> None:
        self._seen: set[str] = set()

    def seen(self, message_id: str) -> bool:
        return message_id in self._seen

    def mark(self, message_id: str) -> None:
        self._seen.add(message_id)
