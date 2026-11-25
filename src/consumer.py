import os
import argparse

from confluent_kafka import Consumer, KafkaError, KafkaException
from pydantic import ValidationError

from event_store import get_connection, store_event
from shipment_event import ShipmentEvent


TOPIC = "logistics.shipment.events.v1"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=11)
    parser.add_argument("--idle-seconds", type=int, default=20)
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Keep consuming until stopped with Control+C",
    )
    args = parser.parse_args()

    if args.max_messages < 1:
        parser.error("--max-messages must be positive")

    group_id = os.getenv(
        "KAFKA_GROUP_ID",
        "project04-postgres-batch-v1",
    )

    consumer = Consumer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    processed = 0
    inserted = 0
    duplicates = 0
    alerts = 0

    try:
        with get_connection() as conn:
            conn.autocommit = True

            consumer.subscribe([TOPIC])

            print("Kafka -> PostgreSQL batch consumer started")
            print(f"Consumer group: {group_id}")

            idle_seconds = 0

            while args.continuous or processed < args.max_messages:
                message = consumer.poll(timeout=1.0)

                if message is None:
                    idle_seconds += 1

                    if not args.continuous and idle_seconds >= args.idle_seconds:
                        raise TimeoutError(
                            f"Received {processed} of "
                            f"{args.max_messages} expected messages"
                        )
                    continue

                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(message.error())

                idle_seconds = 0

                try:
                    event = ShipmentEvent.model_validate_json(
                        message.value()
                    )
                except ValidationError as exc:
                    print(
                        f"INVALID EVENT at Kafka offset "
                        f"{message.offset()}"
                    )
                    raise RuntimeError(
                        "Event validation failed; offset not committed"
                    ) from exc

                was_inserted = store_event(
                    conn,
                    event,
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )

                if was_inserted:
                    inserted += 1
                    result = "STORED"

                    if (event.event_type == "SHIPMENT_DELAYED"
                        and event.delay_days >= 5):
                        alerts += 1
                else:
                    duplicates += 1
                    result = "DUPLICATE"

                # Database transaction has completed successfully.
                # A failed offset commit leaves the event replayable.
                consumer.commit(
                    message=message,
                    asynchronous=False,
                )

                processed += 1

                print(
                    f"[{processed}/{'∞' if args.continuous else args.max_messages}] "
                    f"{result} | {event.shipment_id} | "
                    f"{event.event_type} | "
                    f"delay={event.delay_days} | "
                    f"offset={message.offset()}"
                )

            print("\nBATCH PROCESSING COMPLETE")
            print(f"Processed: {processed}")
            print(f"New database events: {inserted}")
            print(f"Duplicates skipped: {duplicates}")
            print(f"New high-delay alerts: {alerts}")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
