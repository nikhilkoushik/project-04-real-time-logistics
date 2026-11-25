import time
import uuid
from datetime import datetime, date, timedelta, timezone

from confluent_kafka import Producer
from shipment_event import ShipmentEvent


TOPIC = "logistics.shipment.events.v1"

SHIPMENTS = [
    ("SUP-001", "FOODS_1_001", 120, 5),
    ("SUP-002", "FOODS_1_002", 90, 7),
    ("SUP-003", "FOODS_1_003", 160, 2),
    ("SUP-004", "FOODS_1_004", 110, 6),
    ("SUP-005", "FOODS_1_005", 80, 8),
]


def main():
    producer = Producer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "client.id": "project04-streaming-simulator",
        "enable.idempotence": True,
    })

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%d%H%M%S%f"
    )

    expected_date = datetime.now(
        timezone.utc
    ).date() + timedelta(days=3)

    events_sent = 0

    def publish(event):
        nonlocal events_sent

        delivery_results = []

        def callback(error, message):
            delivery_results.append(
                (error, message.offset() if not error else None)
            )

        producer.produce(
            TOPIC,
            key=event.shipment_id.encode("utf-8"),
            value=event.model_dump_json().encode("utf-8"),
            callback=callback,
        )

        remaining = producer.flush(timeout=30)

        if (
            remaining != 0
            or len(delivery_results) != 1
            or delivery_results[0][0] is not None
        ):
            raise RuntimeError(
                f"Kafka delivery failed for {event.shipment_id}: "
                f"{delivery_results}"
            )

        events_sent += 1

        print(
            f"[{events_sent:02d}] "
            f"{event.shipment_id} | "
            f"{event.event_type} | "
            f"delay={event.delay_days} | "
            f"offset={delivery_results[0][1]}",
            flush=True,
        )

        time.sleep(0.5)

    for index, (supplier, item, quantity, delay) in enumerate(
        SHIPMENTS, start=1
    ):
        shipment_id = f"SHIP-SIM-{run_id}-{index:02d}"
        purchase_order_id = f"PO-SIM-{run_id}-{index:02d}"

        def build_event(event_type, delay_days):
            return ShipmentEvent(
                event_id=str(uuid.uuid4()),
                event_type=event_type,
                event_time=datetime.now(timezone.utc),
                shipment_id=shipment_id,
                purchase_order_id=purchase_order_id,
                supplier_id=supplier,
                store_id="CA_1",
                item_id=item,
                quantity=quantity,
                expected_delivery_date=expected_date,
                revised_delivery_date=(
                    expected_date
                    + timedelta(days=delay_days)
                ),
                delay_days=delay_days,
            )

        publish(build_event("SHIPMENT_DISPATCHED", 0))
        publish(build_event("SHIPMENT_DELAYED", delay))

        if index in (1, 2):
            publish(build_event("SHIPMENT_DELIVERED", delay))

    print(f"\nSUCCESS: {events_sent} events published")
    print("Shipments simulated: 5")
    print("Simulated deliveries: 2")
    print(f"Simulation run ID: {run_id}")


if __name__ == "__main__":
    main()
