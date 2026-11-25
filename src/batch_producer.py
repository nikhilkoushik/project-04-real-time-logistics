import uuid
from datetime import date, datetime, timedelta, timezone

from confluent_kafka import Producer
from shipment_event import ShipmentEvent


TOPIC = "logistics.shipment.events.v1"

# Synthetic shipments, deliberately aligned to the
# CA_1 store and FOODS_1 SKU format used in Project 3.
SHIPMENTS = [
    ("SUP-001", "FOODS_1_001", 120, 0),
    ("SUP-001", "FOODS_1_002", 100, 5),
    ("SUP-002", "FOODS_1_003", 90, 2),
    ("SUP-002", "FOODS_1_004", 150, 7),
    ("SUP-003", "FOODS_1_005", 80, 0),
    ("SUP-003", "FOODS_1_006", 200, 3),
    ("SUP-004", "FOODS_1_007", 110, 6),
    ("SUP-004", "FOODS_1_008", 75, 0),
    ("SUP-005", "FOODS_1_009", 140, 4),
    ("SUP-005", "FOODS_1_010", 95, 8),
]


def main():
    producer = Producer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "client.id": "project04-batch-producer",
        "enable.idempotence": True,
    })

    delivery_errors = []
    delivered = []

    def delivery_report(error, message):
        if error:
            delivery_errors.append(str(error))
        else:
            delivered.append(message.offset())

    base_time = datetime.now(timezone.utc)
    base_delivery = date(2026, 12, 5)

    for index, (supplier, item, quantity, delay) in enumerate(
        SHIPMENTS, start=1
    ):
        if delay >= 1:
            event_type = "SHIPMENT_DELAYED"
        elif index % 2 == 0:
            event_type = "SHIPMENT_DELIVERED"
        else:
            event_type = "SHIPMENT_DISPATCHED"

        event = ShipmentEvent(
            event_id=str(uuid.uuid4()),
            event_type=event_type,
            event_time=base_time + timedelta(seconds=index),
            shipment_id=f"SHIP-BATCH-{index:03d}",
            purchase_order_id=f"PO-BATCH-{index:03d}",
            supplier_id=supplier,
            store_id="CA_1",
            item_id=item,
            quantity=quantity,
            expected_delivery_date=base_delivery,
            revised_delivery_date=(
                base_delivery + timedelta(days=delay)
            ),
            delay_days=delay,
        )

        producer.produce(
            topic=TOPIC,
            key=event.shipment_id.encode("utf-8"),
            value=event.model_dump_json().encode("utf-8"),
            callback=delivery_report,
        )

        producer.poll(0)

        print(
            f"Queued {event.shipment_id} | "
            f"{supplier} | {event_type} | "
            f"delay={delay} days"
        )

    remaining = producer.flush(timeout=30)

    if remaining or delivery_errors:
        raise RuntimeError(
            f"Kafka delivery incomplete: "
            f"remaining={remaining}, errors={delivery_errors}"
        )

    if len(delivered) != len(SHIPMENTS):
        raise RuntimeError(
            f"Expected {len(SHIPMENTS)} acknowledgments, "
            f"received {len(delivered)}"
        )

    print(f"\nSUCCESS: {len(delivered)} Kafka events delivered")
    print(f"Offsets: {sorted(delivered)}")


if __name__ == "__main__":
    main()
