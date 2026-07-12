from queue_patterns import core
from queue_patterns.demo import run_demo


def test_demo_exercita_todos_os_padroes():
    report = run_demo(count=12, seed=42)

    # todo evento não-duplicado termina processado ou na DLQ
    assert report.outcomes[core.PROCESSED] + len(report.dlq) == 12
    # a duplicata plantada é ignorada pela idempotência
    assert report.outcomes[core.SKIPPED] == 1
    # o seed garante que retries e DLQ aparecem na demonstração
    assert report.retries, "esperava ao menos um retry na demo"
    assert report.dlq, "esperava ao menos uma mensagem na DLQ na demo"


def test_demo_e_deterministica():
    a = run_demo(count=12, seed=42)
    b = run_demo(count=12, seed=42)

    assert a.outcomes == b.outcomes
    assert a.retries == b.retries
