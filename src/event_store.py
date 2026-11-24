import os
from getpass import getuser

import psycopg

from shipment_event import ShipmentEvent


def get_connection():
    db_name = os.getenv("DB_NAME", "project04_logistics")

    if db_name != "project04_logistics":
        raise ValueError(
            "Refusing to write outside the Project 4 database."
        )

    return psycopg.connect(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "5432")),
        dbname=db_name,
        user=os.getenv("DB_USER", getuser()),
        password=os.getenv("DB_PASSWORD") or None,
        connect_timeout=5,
    )


def store_event(
    conn,
    event: ShipmentEvent,
    topic: str,
    partition: int,
    offset: int,
) -> bool:
    """Persist one event and its derived state atomically.

    Returns True for a newly stored event and False for a replay.
    The caller commits the Kafka offset only after this returns.
    """

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO logistics.shipment_events (
                    event_id, schema_version, event_type,
                    event_time, shipment_id, purchase_order_id,
                    supplier_id, store_id, item_id, quantity,
                    expected_delivery_date, revised_delivery_date,
                    delay_days, kafka_topic, kafka_partition,
                    kafka_offset
                )
                VALUES (
                    %(event_id)s, %(schema_version)s,
                    %(event_type)s, %(event_time)s,
                    %(shipment_id)s, %(purchase_order_id)s,
                    %(supplier_id)s, %(store_id)s,
                    %(item_id)s, %(quantity)s,
                    %(expected_delivery_date)s,
                    %(revised_delivery_date)s,
                    %(delay_days)s, %(topic)s,
                    %(partition)s, %(offset)s
                )
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                {
                    **event.model_dump(),
                    "topic": topic,
                    "partition": partition,
                    "offset": offset,
                },
            )

            inserted = cur.fetchone()

            if inserted is None:
                return False

            cur.execute(
                """
                INSERT INTO logistics.shipment_status (
                    shipment_id, purchase_order_id,
                    supplier_id, store_id, item_id, quantity,
                    latest_event_id, latest_event_type,
                    latest_event_time, expected_delivery_date,
                    revised_delivery_date, delay_days
                )
                VALUES (
                    %(shipment_id)s, %(purchase_order_id)s,
                    %(supplier_id)s, %(store_id)s,
                    %(item_id)s, %(quantity)s,
                    %(event_id)s, %(event_type)s,
                    %(event_time)s, %(expected_delivery_date)s,
                    %(revised_delivery_date)s, %(delay_days)s
                )
                ON CONFLICT (shipment_id)
                DO UPDATE SET
                    purchase_order_id = EXCLUDED.purchase_order_id,
                    supplier_id = EXCLUDED.supplier_id,
                    store_id = EXCLUDED.store_id,
                    item_id = EXCLUDED.item_id,
                    quantity = EXCLUDED.quantity,
                    latest_event_id = EXCLUDED.latest_event_id,
                    latest_event_type = EXCLUDED.latest_event_type,
                    latest_event_time = EXCLUDED.latest_event_time,
                    expected_delivery_date =
                        EXCLUDED.expected_delivery_date,
                    revised_delivery_date =
                        EXCLUDED.revised_delivery_date,
                    delay_days = EXCLUDED.delay_days,
                    updated_at = NOW()
                WHERE (
                    EXCLUDED.latest_event_time,
                    EXCLUDED.latest_event_id
                ) > (
                    logistics.shipment_status.latest_event_time,
                    logistics.shipment_status.latest_event_id
                )
                """,
                event.model_dump(),
            )

            if event.delay_days >= 5:
                cur.execute(
                    """
                    INSERT INTO logistics.risk_alerts (
                        event_id, shipment_id, supplier_id,
                        alert_type, severity, delay_days
                    )
                    VALUES (
                        %(event_id)s, %(shipment_id)s,
                        %(supplier_id)s,
                        'SUPPLIER_DELAY', 'HIGH',
                        %(delay_days)s
                    )
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    event.model_dump(),
                )

            return True
