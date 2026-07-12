"""Configuração via variáveis de ambiente."""

import os

# Fila de trabalho, filas de espera (retry) e parking lot (DLQ)
WORK_QUEUE = "shipments.work"
DLQ_QUEUE = "shipments.dlq"


def amqp_url() -> str:
    return os.environ.get("AMQP_URL", "amqp://guest:guest@localhost:5672/%2F")


def retry_delays() -> list[int]:
    """
    Espera (em segundos) antes de cada nova tentativa.
    O tamanho da lista define o máximo de retentativas antes da DLQ.
    """
    raw = os.environ.get("RETRY_DELAYS", "5,15,60")
    return [int(part) for part in raw.split(",") if part.strip()]


def retry_queue(delay: int) -> str:
    return f"shipments.retry.{delay}s"
