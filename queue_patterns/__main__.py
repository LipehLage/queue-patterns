"""CLI: python -m queue_patterns {demo|produce|consume}"""

import argparse
import logging
import random
import sys


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(message)s")

    parser = argparse.ArgumentParser(
        prog="queue_patterns",
        description="Padrões de resiliência em mensageria (retry, DLQ, idempotência)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="fluxo completo em memória, sem RabbitMQ")
    p_demo.add_argument("--count", type=int, default=12, help="eventos gerados")
    p_demo.add_argument("--seed", type=int, default=42, help="semente do gerador")

    p_produce = sub.add_parser("produce", help="publica eventos no RabbitMQ (AMQP_URL)")
    p_produce.add_argument("--count", type=int, default=12)
    p_produce.add_argument("--seed", type=int, default=42)

    p_consume = sub.add_parser("consume", help="consome a fila de trabalho do RabbitMQ")
    p_consume.add_argument("--max-messages", type=int, default=None)

    args = parser.parse_args()

    if args.command == "demo":
        from .demo import print_report, run_demo

        print_report(run_demo(count=args.count, seed=args.seed))
        return

    if args.command == "produce":
        from .config import retry_delays
        from .events import ShipmentEvent
        from .rabbit import produce

        rng = random.Random(args.seed)
        ceiling = len(retry_delays()) + 1
        events = [
            ShipmentEvent(
                order_id=f"PED-{1000 + i}",
                fail_times=rng.choices([0, 1, 2, ceiling], weights=[6, 2, 2, 1])[0],
            )
            for i in range(args.count)
        ]
        produce(events)
        return

    from .rabbit import consume

    consume(max_messages=args.max_messages)


if __name__ == "__main__":
    main()
