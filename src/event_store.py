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
    """
    Atomically persist an event and update derived shipment state.

    Returns True for a new event and False for an event-ID replay.

    Only an event accepted as the latest shipment state may
    create or resolve an operational risk alert.
    """

    params = {
        **event.model_dump(),
        "topic": topic,
        "partition": partition,
        "offset": offset,
    }

    with conn.transaction():
        with conn.cursor() as cur:

            # 1. Store immutable event history.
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
                params,
            )

            if cur.fetchone() is None:
                return False

            # 2. Update current state only when event is newer.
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
                RETURNING shipment_id
                """,
                params,
            )

            state_updated = cur.fetchone() is not None

            # Keep older events in history, but never let
            # them change the latest operational risk state.
            if not state_updated:
                return True

            # 3. Resolve historical open alerts on delivery.
            if event.event_type == "SHIPMENT_DELIVERED":
                cur.execute(
                    """
                    UPDATE logistics.risk_alerts
                    SET
                        status = 'RESOLVED',
                        resolved_at = NOW(),
                        resolution_event_id = %(event_id)s,
                        resolution_reason = 'SHIPMENT_DELIVERED'
                    WHERE shipment_id = %(shipment_id)s
                      AND status = 'OPEN'
                    """,
                    params,
                )

            # 4. Generate alerts for current delayed shipments.
            elif (
                event.event_type == "SHIPMENT_DELAYED"
                and event.delay_days >= 5
            ):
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
                    params,
                )

            return True
