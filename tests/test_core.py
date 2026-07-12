from queue_patterns import core
from queue_patterns.events import ShipmentEvent
from queue_patterns.idempotency import SeenStore

DELAYS = [5, 15, 60]


def test_sucesso_na_primeira_tentativa():
    store = SeenStore()
    event = ShipmentEvent(order_id="PED-1", fail_times=0)

    outcome = core.handle(event, attempt=0, store=store, delays=DELAYS)

    assert outcome.action == core.PROCESSED
    assert store.seen(event.message_id)


def test_falha_vai_para_retry_com_backoff_crescente():
    store = SeenStore()
    event = ShipmentEvent(order_id="PED-2", fail_times=2)

    first = core.handle(event, attempt=0, store=store, delays=DELAYS)
    second = core.handle(event, attempt=1, store=store, delays=DELAYS)

    assert (first.action, first.delay) == (core.RETRY, 5)
    assert (second.action, second.delay) == (core.RETRY, 15)


def test_recupera_apos_retries():
    store = SeenStore()
    event = ShipmentEvent(order_id="PED-3", fail_times=2)

    outcome = core.handle(event, attempt=2, store=store, delays=DELAYS)

    assert outcome.action == core.PROCESSED


def test_tentativas_esgotadas_vao_para_dlq():
    store = SeenStore()
    event = ShipmentEvent(order_id="PED-4", fail_times=99)

    # última retentativa permitida ainda é RETRY; a seguinte vai para DLQ
    last_retry = core.handle(event, attempt=len(DELAYS) - 1, store=store, delays=DELAYS)
    exhausted = core.handle(event, attempt=len(DELAYS), store=store, delays=DELAYS)

    assert (last_retry.action, last_retry.delay) == (core.RETRY, 60)
    assert exhausted.action == core.DLQ
    assert not store.seen(event.message_id)


def test_duplicata_e_ignorada():
    store = SeenStore()
    event = ShipmentEvent(order_id="PED-5", fail_times=0)

    core.handle(event, attempt=0, store=store, delays=DELAYS)
    duplicate = core.handle(event, attempt=0, store=store, delays=DELAYS)

    assert duplicate.action == core.SKIPPED
