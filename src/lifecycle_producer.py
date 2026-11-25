from datetime import date, datetime, timezone

from confluent_kafka import Producer

from shipment_event import ShipmentEvent


TOPIC = "logistics.shipment.events.v1"


def main():
    # A reproducible synthetic delivery event.
    # The simulated delivery occurs after the original delay event.
    event = ShipmentEvent(
        event_id="evt-sim-delivery-ship-10001-v1",
        event_type="SHIPMENT_DELIVERED",
        event_time=datetime(
            2026, 12, 2, 12, 0, tzinfo=timezone.utc
        ),
        shipment_id="SHIP-10001",
        purchase_order_id="PO-10001",
        supplier_id="SUP-001",
        store_id="CA_1",
        item_id="FOODS_1_099",
        quantity=120,
        expected_delivery_date=date(2026, 11, 26),
        revised_delivery_date=date(2026, 12, 1),
        delay_days=5,
    )

    errors = []
    delivered = []

    def callback(error, message):
        if error is not None:
            errors.append(str(error))
        else:
            delivered.append(message.offset())

    producer = Producer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "client.id": "project04-lifecycle-producer",
        "enable.idempotence": True,
    })

    producer.produce(
        topic=TOPIC,
        key=event.shipment_id.encode("utf-8"),
        value=event.model_dump_json().encode("utf-8"),
        callback=callback,
    )

    remaining = producer.flush(timeout=30)

    if remaining or errors or len(delivered) != 1:
        raise RuntimeError(
            f"Delivery failed: remaining={remaining}, "
            f"errors={errors}, acknowledgments={delivered}"
        )

    print("SUCCESS: Synthetic delivery event published")
    print(f"Shipment: {event.shipment_id}")
    print(f"Event type: {event.event_type}")
    print(f"Simulated event time: {event.event_time}")
    print(f"Kafka offset: {delivered[0]}")


if __name__ == "__main__":
    main()
