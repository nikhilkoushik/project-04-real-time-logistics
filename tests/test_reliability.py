from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest
from pydantic import ValidationError

from event_store import get_connection, store_event
from shipment_event import ShipmentEvent


class RollbackTest(Exception):
    pass


def make_event(**changes):
    shipment_id = f"TEST-SHIP-{uuid4().hex}"

    values = {
        "event_id": str(uuid4()),
        "event_type": "SHIPMENT_DELAYED",
        "event_time": datetime.now(timezone.utc),
        "shipment_id": shipment_id,
        "purchase_order_id": f"TEST-PO-{uuid4().hex}",
        "supplier_id": "TEST-SUPPLIER",
        "store_id": "CA_1",
        "item_id": "FOODS_1_099",
        "quantity": 120,
        "expected_delivery_date": date(2026, 11, 26),
        "revised_delivery_date": date(2026, 12, 1),
        "delay_days": 5,
    }

    values.update(changes)
    return ShipmentEvent(**values)


def test_valid_delay_event():
    event = make_event()
    assert event.delay_days == 5
    assert event.event_type == "SHIPMENT_DELAYED"


def test_reject_incorrect_delay():
    with pytest.raises(ValidationError):
        make_event(delay_days=2)


def test_reject_negative_quantity():
    with pytest.raises(ValidationError):
        make_event(quantity=-10)


def test_reject_missing_timezone():
    with pytest.raises(ValidationError):
        make_event(event_time=datetime(2026, 11, 24, 12, 0))


def test_duplicate_and_older_event_do_not_replace_status():
    first = make_event()
    older = make_event(
        shipment_id=first.shipment_id,
        purchase_order_id=first.purchase_order_id,
        event_time=first.event_time - timedelta(hours=1),
        delay_days=2,
        revised_delivery_date=date(2026, 11, 28),
    )

    with get_connection() as conn:
        conn.autocommit = True

        # All writes in this test are rolled back.
        with pytest.raises(RollbackTest):
            with conn.transaction():
                assert store_event(
                    conn, first, "test.shipments", 0, 100
                ) is True

                assert store_event(
                    conn, first, "test.shipments", 0, 101
                ) is False

                assert store_event(
                    conn, older, "test.shipments", 0, 102
                ) is True

                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM logistics.shipment_events
                        WHERE shipment_id = %s
                        """,
                        (first.shipment_id,),
                    )
                    assert cur.fetchone()[0] == 2

                    cur.execute(
                        """
                        SELECT latest_event_id, delay_days
                        FROM logistics.shipment_status
                        WHERE shipment_id = %s
                        """,
                        (first.shipment_id,),
                    )
                    latest_id, latest_delay = cur.fetchone()
                    assert latest_id == first.event_id
                    assert latest_delay == 5

                    cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM logistics.risk_alerts
                        WHERE shipment_id = %s
                        """,
                        (first.shipment_id,),
                    )
                    assert cur.fetchone()[0] == 1

                raise RollbackTest()

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM logistics.shipment_events
                WHERE shipment_id = %s
                """,
                (first.shipment_id,),
            )
            assert cur.fetchone()[0] == 0


def test_database_failure_rolls_back_event():
    valid = make_event()

    # Construct an intentionally invalid model to test the
    # database CHECK constraint, bypassing Pydantic on purpose.
    invalid = valid.model_construct(
        **{
            **valid.model_dump(),
            "quantity": -10,
        }
    )

    with get_connection() as conn:
        conn.autocommit = True

        with pytest.raises(psycopg.errors.CheckViolation):
            store_event(
                conn, invalid, "test.shipments", 0, 200
            )

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM logistics.shipment_events
                WHERE event_id = %s
                """,
                (invalid.event_id,),
            )
            assert cur.fetchone()[0] == 0


def test_delivery_resolves_alert_and_stale_event_cannot_reopen():
    delayed = make_event()

    delivered = make_event(
        shipment_id=delayed.shipment_id,
        purchase_order_id=delayed.purchase_order_id,
        event_type="SHIPMENT_DELIVERED",
        event_time=delayed.event_time + timedelta(minutes=2),
        delay_days=5,
    )

    stale_delay = make_event(
        shipment_id=delayed.shipment_id,
        purchase_order_id=delayed.purchase_order_id,
        event_time=delayed.event_time + timedelta(minutes=1),
        delay_days=5,
    )

    with get_connection() as conn:
        conn.autocommit = True

        with pytest.raises(RollbackTest):
            with conn.transaction():

                assert store_event(
                    conn, delayed, "test.lifecycle", 0, 301
                ) is True

                assert store_event(
                    conn, delivered, "test.lifecycle", 0, 302
                ) is True

                # This event arrived after delivery but has
                # an earlier event timestamp.
                assert store_event(
                    conn, stale_delay, "test.lifecycle", 0, 303
                ) is True

                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT latest_event_id, latest_event_type
                        FROM logistics.shipment_status
                        WHERE shipment_id = %s
                        """,
                        (delayed.shipment_id,),
                    )
                    assert cur.fetchone() == (
                        delivered.event_id,
                        "SHIPMENT_DELIVERED",
                    )

                    cur.execute(
                        """
                        SELECT
                            status,
                            resolution_event_id,
                            resolution_reason
                        FROM logistics.risk_alerts
                        WHERE shipment_id = %s
                        """,
                        (delayed.shipment_id,),
                    )

                    assert cur.fetchall() == [
                        (
                            "RESOLVED",
                            delivered.event_id,
                            "SHIPMENT_DELIVERED",
                        )
                    ]

                raise RollbackTest()

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM logistics.shipment_events
                WHERE shipment_id = %s
                """,
                (delayed.shipment_id,),
            )
            assert cur.fetchone()[0] == 0
