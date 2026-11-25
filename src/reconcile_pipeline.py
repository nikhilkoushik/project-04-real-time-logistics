import os
import sys

from confluent_kafka import Consumer, TopicPartition

from event_store import get_connection


TOPIC = "logistics.shipment.events.v1"
GROUP = os.getenv(
    "KAFKA_GROUP_ID",
    "project04-postgres-batch-v1",
)


def main():
    consumer = Consumer({
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
        "group.id": GROUP,
        "enable.auto.commit": False,
    })

    try:
        partition = TopicPartition(TOPIC, 0)

        earliest, latest = consumer.get_watermark_offsets(
            partition,
            timeout=10,
            cached=False,
        )

        committed = consumer.committed(
            [partition],
            timeout=10,
        )[0].offset

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        COUNT(*),
                        COUNT(DISTINCT kafka_offset),
                        MIN(kafka_offset),
                        MAX(kafka_offset)
                    FROM logistics.shipment_events
                    WHERE kafka_topic = %s
                      AND kafka_partition = 0
                    """,
                    (TOPIC,),
                )

                count, distinct_count, first, last = cur.fetchone()

                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM generate_series(%s::BIGINT, %s::BIGINT) AS expected(offset_num)
                    LEFT JOIN logistics.shipment_events e
                      ON e.kafka_topic = %s
                     AND e.kafka_partition = 0
                     AND e.kafka_offset = expected.offset_num
                    WHERE e.event_id IS NULL
                    """,
                    (earliest, latest - 1, TOPIC),
                )

                missing = cur.fetchone()[0]

        lag = (
            latest - committed
            if committed >= 0
            else None
        )

        # Consistent only when the retained Kafka range is
        # fully stored and the consumer group is caught up.
        healthy = (
            committed >= 0
            and lag == 0
            and missing == 0
        )

        print("\nKAFKA -> POSTGRESQL RECONCILIATION")
        print(f"Topic: {TOPIC}")
        print(f"Consumer group: {GROUP}")
        print(f"Kafka earliest offset: {earliest}")
        print(f"Kafka log-end offset: {latest}")
        print(f"Committed offset: {committed}")
        print(f"Consumer lag: {lag}")
        print(f"Database event count: {count}")
        print(f"Unique database offsets: {distinct_count}")
        print(f"First stored offset: {first}")
        print(f"Last stored offset: {last}")
        print(f"Missing retained Kafka offsets: {missing}")
        print(f"Pipeline synchronized: {healthy}")

        if not healthy:
            sys.exit(1)

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
