
"""
Project 04: Supply Chain Data Quality Monitoring

Checks:
1. PostgreSQL connectivity
2. Shipment event integrity
3. Supplier metrics
4. Risk alert lifecycle integrity
5. Shipment data freshness

Schedule: Daily at 9:00 AM America/Chicago
"""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg
from airflow.sdk import dag, task


DB_CONFIG = {
    "dbname": "project04_logistics",
    "host": "localhost",
    "port": 5432,
    "connect_timeout": 5,
}


@dag(
    dag_id="project04_supply_chain_quality",
    description="Supply chain data quality and risk monitoring",
    schedule="0 9 * * *",
    start_date=datetime(
        2026, 12, 2, tzinfo=ZoneInfo("America/Chicago")
    ),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["project04", "supply-chain", "monitoring"],
)
def supply_chain_quality():

    @task
    def check_postgres_connection():
        with psycopg.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT current_database()")
                db_name = cur.fetchone()[0]

        print(f"SUCCESS: Connected to {db_name}")
        return db_name

    @task
    def validate_shipment_events(_db_name):
        with psycopg.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        COUNT(*),
                        COUNT(*) FILTER (
                            WHERE shipment_id IS NULL
                               OR supplier_id IS NULL
                               OR event_id IS NULL
                        ),
                        COUNT(*) - COUNT(DISTINCT event_id)
                    FROM logistics.shipment_events
                """)
                total, missing, duplicates = cur.fetchone()

        print(f"Shipment events: {total}")
        print(f"Missing identifiers: {missing}")
        print(f"Duplicate event IDs: {duplicates}")

        if total == 0 or missing > 0 or duplicates > 0:
            raise ValueError(
                "Shipment event integrity check failed"
            )

        print("SUCCESS: Shipment events validated")
        return total

    @task
    def validate_supplier_metrics(_event_count):
        with psycopg.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        COUNT(*),
                        COUNT(DISTINCT supplier_id),
                        COUNT(*) FILTER (
                            WHERE supplier_id IS NULL
                        )
                    FROM logistics.shipment_status
                """)
                shipments, suppliers, missing = cur.fetchone()

        print(f"Shipments: {shipments}")
        print(f"Suppliers: {suppliers}")

        if shipments == 0 or suppliers == 0 or missing > 0:
            raise ValueError(
                "Supplier metrics validation failed"
            )

        print("SUCCESS: Supplier metrics validated")
        return suppliers

    @task
    def validate_risk_alerts(_supplier_count):
        with psycopg.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        COUNT(*),
                        COUNT(*) FILTER (
                            WHERE status = 'OPEN'
                        ),
                        COUNT(*) FILTER (
                            WHERE status = 'RESOLVED'
                        ),
                        COUNT(*) FILTER (
                            WHERE status IS NULL
                               OR status NOT IN (
                                   'OPEN', 'RESOLVED'
                               )
                               OR (
                                   status = 'OPEN'
                                   AND resolved_at IS NOT NULL
                               )
                               OR (
                                   status = 'RESOLVED'
                                   AND resolved_at IS NULL
                               )
                        )
                    FROM logistics.risk_alerts
                """)
                total, open_alerts, resolved, invalid = (
                    cur.fetchone()
                )

        print(f"Total risk alerts: {total}")
        print(f"Open alerts: {open_alerts}")
        print(f"Resolved alerts: {resolved}")
        print(f"Invalid alert records: {invalid}")

        if invalid > 0:
            raise ValueError(
                f"Risk alert lifecycle inconsistencies: "
                f"{invalid}"
            )

        print(
            "SUCCESS: Risk alert lifecycle validated"
        )
        return total

    @task
    def monitor_data_freshness(_alert_count):
        with psycopg.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT MAX(received_at)
                    FROM logistics.shipment_events
                """)
                latest_event = cur.fetchone()[0]

        if latest_event is None:
            raise ValueError(
                "No shipment ingestion timestamp found"
            )

        now = datetime.now(timezone.utc)

        age_hours = (
            now - latest_event.astimezone(timezone.utc)
        ).total_seconds() / 3600

        print(f"Last received event: {latest_event}")
        print(f"Data age: {age_hours:.2f} hours")

        if age_hours > 24:
            print(
                "WARNING: Shipment data is older "
                "than 24 hours. "
                "Freshness check is report-only."
            )
        else:
            print(
                "SUCCESS: Shipment data is fresh"
            )

        print(
            "SUCCESS: Freshness monitoring completed"
        )
        return age_hours

    connection = check_postgres_connection()

    events = validate_shipment_events(connection)

    suppliers = validate_supplier_metrics(events)

    alerts = validate_risk_alerts(suppliers)

    monitor_data_freshness(alerts)


supply_chain_quality()
