"""
Demo em memória: executa o fluxo completo (retry, DLQ, dedup) sem RabbitMQ.

As filas de espera são simuladas sem dormir de verdade — o relatório
registra o backoff que cada mensagem cumpriria no broker real.
"""

import random
from collections import Counter
from dataclasses import dataclass, field

from . import core
from .config import retry_delays
from .events import ShipmentEvent
from .idempotency import SeenStore


@dataclass
class DemoReport:
    outcomes: Counter = field(default_factory=Counter)
    retries: list[tuple[str, int, int]] = field(default_factory=list)  # (order, attempt, delay)
    dlq: list[str] = field(default_factory=list)
    duplicates: list[str] = field(default_factory=list)


def run_demo(count: int = 12, seed: int = 42) -> DemoReport:
    rng = random.Random(seed)
    delays = retry_delays()
    store = SeenStore()
    report = DemoReport()

    # fail_times 0 = processa de primeira; 1-2 = recupera após retry
    events = [
        ShipmentEvent(
            order_id=f"PED-{1000 + i}",
            fail_times=rng.choices([0, 1, 2], weights=[6, 2, 2])[0],
        )
        for i in range(count)
    ]
    # garante que a demo sempre mostra os dois extremos: um evento que
    # nunca recupera (termina na DLQ) e uma entrega duplicada (dedup)
    events[0].fail_times = 0
    events[-1].fail_times = len(delays) + 1

    queue: list[tuple[ShipmentEvent, int]] = [(e, 0) for e in events]
    queue.append((events[0], 0))

    while queue:
        event, attempt = queue.pop(0)
        outcome = core.handle(event, attempt, store, delays)
        report.outcomes[outcome.action] += 1
        if outcome.action == core.RETRY:
            report.retries.append((event.order_id, attempt + 1, outcome.delay))
            queue.append((event, attempt + 1))
        elif outcome.action == core.DLQ:
            report.dlq.append(event.order_id)
        elif outcome.action == core.SKIPPED:
            report.duplicates.append(event.order_id)

    return report


def print_report(report: DemoReport) -> None:
    print("=== queue-patterns · demo em memória ===\n")
    for order, attempt, delay in report.retries:
        print(f"  retry    {order}: tentativa {attempt} falhou -> espera de {delay}s")
    for order in report.dlq:
        print(f"  dlq      {order}: tentativas esgotadas -> parking lot")
    for order in report.duplicates:
        print(f"  dedup    {order}: entrega duplicada ignorada (idempotência)")
    print("\n--- resumo ---")
    for action in (core.PROCESSED, core.RETRY, core.DLQ, core.SKIPPED):
        print(f"  {action:<10} {report.outcomes.get(action, 0)}")
