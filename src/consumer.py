import os
from confluent_kafka import Consumer, KafkaError, KafkaException
from pydantic import ValidationError

from event_store import get_connection, store_event
from shipment_event import ShipmentEvent


TOPIC = "logistics.shipment.events.v1"
GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID",
    "project04-postgres-writer-v1",
)


def main():
    consumer = Consumer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "broker.address.family": "v4",
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )

    try:
        with get_connection() as conn:
            # Let store_event manage each transaction.
            conn.autocommit = True

            consumer.subscribe([TOPIC])
            print("Kafka → PostgreSQL consumer started")
            print(f"Consumer group: {GROUP_ID}")

            empty_polls = 0

            while empty_polls < 6:
                message = consumer.poll(timeout=5.0)

                if message is None:
                    empty_polls += 1
                    continue

                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(message.error())

                empty_polls = 0

                try:
                    event = ShipmentEvent.model_validate_json(
                        message.value()
                    )
                except ValidationError as error:
                    print("Invalid event; offset NOT committed.")
                    raise RuntimeError(
                        "Event validation failed"
                    ) from error

                inserted = store_event(
                    conn,
                    event,
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )

                if inserted:
                    print(f"STORED: {event.event_id}")
                    print(f"Shipment: {event.shipment_id}")
                    print(f"Delay: {event.delay_days} days")

                    if event.delay_days >= 5:
                        print("HIGH-SEVERITY DELAY ALERT CREATED")
                else:
                    print(f"DUPLICATE SKIPPED: {event.event_id}")

                consumer.commit(
                    message=message,
                    asynchronous=False,
                )

                print("Database transaction complete.")
                print("Kafka offset committed.")

                # Initial integration test: handle one event.
                return

            raise TimeoutError(
                "No new Kafka event available for this consumer group."
            )

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
