
import uuid
from datetime import date, datetime, timezone

from confluent_kafka import Producer
from shipment_event import ShipmentEvent

TOPIC = "logistics.shipment.events.v1"


def delivery_report(error, message):
    if error is not None:
        print(f"Delivery failed: {error}")
    else:
        print(
            f"Delivered to topic={message.topic()} "
            f"partition={message.partition()} "
            f"offset={message.offset()}"
        )


def main():
    event = ShipmentEvent(
        event_id=str(uuid.uuid4()),
        event_type="SHIPMENT_DELAYED",
        event_time=datetime.now(timezone.utc),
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

    producer = Producer({
        "bootstrap.servers": "127.0.0.1:9092",
            "broker.address.family": "v4",
        "client.id": "project04-shipment-producer",
        "enable.idempotence": True,
    })

    delivery_errors = []

    def checked_delivery_report(error, message):
        delivery_report(error, message)
        if error is not None:
            delivery_errors.append(str(error))

    producer.produce(
        topic=TOPIC,
        key=event.shipment_id.encode("utf-8"),
        value=event.model_dump_json().encode("utf-8"),
        callback=checked_delivery_report,
    )

    remaining = producer.flush(timeout=15)

    if remaining or delivery_errors:
        raise RuntimeError(
            f"Kafka delivery failed: remaining={remaining}, "
            f"errors={delivery_errors}"
        )

    print("Shipment delay event published successfully!")
    print(event.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
