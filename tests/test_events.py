from queue_patterns.events import ShipmentEvent


def test_roundtrip_json():
    event = ShipmentEvent(order_id="PED-77", fail_times=2)

    restored = ShipmentEvent.from_json(event.to_json())

    assert restored == event


def test_message_id_unico_por_evento():
    a = ShipmentEvent(order_id="PED-1")
    b = ShipmentEvent(order_id="PED-1")

    assert a.message_id != b.message_id
