import argparse
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from shipment_event import ShipmentEvent


TOPIC = "logistics.shipment.events.v1"


def main():
    parser = argparse.ArgumentParser(
        description="Configurable Kafka logistics workload"
    )
    parser.add_argument("--events", type=int, default=100)
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if not 1 <= args.events <= 1000:
        parser.error("--events must be between 1 and 1000")

    if args.rate <= 0:
        parser.error("--rate must be greater than zero")

    rng = random.Random(args.seed)
    run_id = uuid.uuid4().hex[:12]

    producer = Producer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "client.id": "project04-workload-simulator",
        "enable.idempotence": True,
    })

    expected_date = (
        datetime.now(timezone.utc).date()
        + timedelta(days=3)
    )

    base_time = (
        datetime.now(timezone.utc)
        - timedelta(minutes=5)
    )

    acknowledged = []
    errors = []
    published = 0
    shipment_number = 0
    start = time.monotonic()

    def delivery_callback(error, message):
        if error:
            errors.append(str(error))
        else:
            acknowledged.append(message.offset())

    def publish(event):
        nonlocal published

        producer.produce(
            topic=TOPIC,
            key=event.shipment_id.encode("utf-8"),
            value=event.model_dump_json().encode("utf-8"),
            callback=delivery_callback,
        )

        producer.poll(0)
        published += 1

        if published % 25 == 0:
            print(
                f"Published {published}/{args.events} events",
                flush=True,
            )

        target_elapsed = published / args.rate
        remaining_wait = (
            target_elapsed - (time.monotonic() - start)
        )

        if remaining_wait > 0:
            time.sleep(remaining_wait)

    while published < args.events:
        shipment_number += 1

        supplier_id = f"SUP-{rng.randint(1, 5):03d}"
        item_id = f"FOODS_1_{rng.randint(1, 100):03d}"
        quantity = rng.randint(50, 250)
        delay_days = rng.randint(1, 8)

        shipment_id = (
            f"SHIP-LOAD-{run_id}-{shipment_number:04d}"
        )
        purchase_order_id = (
            f"PO-LOAD-{run_id}-{shipment_number:04d}"
        )

        stages = [
            ("SHIPMENT_DISPATCHED", 0),
            ("SHIPMENT_DELAYED", delay_days),
        ]

        if shipment_number % 3 == 0:
            stages.append(
                ("SHIPMENT_DELIVERED", delay_days)
            )

        for event_type, delay in stages:
            if published >= args.events:
                break

            event = ShipmentEvent(
                event_id=str(uuid.uuid4()),
                event_type=event_type,
                event_time=(
                    base_time
                    + timedelta(milliseconds=published * 10)
                ),
                shipment_id=shipment_id,
                purchase_order_id=purchase_order_id,
                supplier_id=supplier_id,
                store_id="CA_1",
                item_id=item_id,
                quantity=quantity,
                expected_delivery_date=expected_date,
                revised_delivery_date=(
                    expected_date
                    + timedelta(days=delay)
                ),
                delay_days=delay,
            )

            publish(event)

    remaining = producer.flush(timeout=60)

    elapsed = time.monotonic() - start

    if (
        remaining
        or errors
        or len(acknowledged) != args.events
    ):
        raise RuntimeError(
            "Kafka delivery incomplete: "
            f"remaining={remaining}, "
            f"acknowledged={len(acknowledged)}, "
            f"errors={errors[:5]}"
        )

    print("\nWORKLOAD COMPLETE")
    print(f"Run ID: {run_id}")
    print(f"Requested events: {args.events}")
    print(f"Kafka acknowledgments: {len(acknowledged)}")
    print(f"Unique shipments: {shipment_number}")
    print(f"Elapsed seconds: {elapsed:.2f}")
    print(
        f"Actual publishing rate: "
        f"{len(acknowledged) / elapsed:.2f} events/sec"
    )
    print(f"Kafka offsets: {min(acknowledged)}-{max(acknowledged)}")


if __name__ == "__main__":
    main()
