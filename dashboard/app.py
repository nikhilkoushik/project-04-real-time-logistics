
import sys
from pathlib import Path

import pandas as pd
import streamlit as st
from psycopg.rows import dict_row

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "src")
)

from event_store import get_connection


st.set_page_config(
    page_title="Supply Chain Control Tower",
    page_icon="🚚",
    layout="wide",
)

st.title("🚚 Supply Chain Control Tower")
st.caption(
    "Project 4 | Kafka → PostgreSQL → Streamlit | "
    "Synthetic logistics data"
)


@st.cache_data(ttl=10)
def load_data():
    with get_connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:

            cur.execute("""
                SELECT
                    COUNT(*) AS total_shipments,
                    COUNT(DISTINCT supplier_id) AS suppliers,
                    COUNT(*) FILTER (
                        WHERE latest_event_type = 'SHIPMENT_DELIVERED'
                    ) AS delivered_shipments
                FROM logistics.shipment_status
            """)
            summary = cur.fetchone()

            cur.execute("""
                SELECT
                    COUNT(*) FILTER (
                        WHERE status = 'OPEN'
                    ) AS open_alerts,
                    COUNT(*) FILTER (
                        WHERE status = 'RESOLVED'
                    ) AS resolved_alerts
                FROM logistics.risk_alerts
            """)
            alerts_summary = cur.fetchone()

            cur.execute("""
                SELECT *
                FROM logistics.supplier_performance
                ORDER BY avg_delay_days DESC
            """)
            suppliers = pd.DataFrame(cur.fetchall())

            cur.execute("""
                SELECT
                    shipment_id,
                    supplier_id,
                    item_id,
                    delay_days,
                    severity,
                    status
                FROM logistics.open_risk_alerts
                ORDER BY delay_days DESC, shipment_id
            """)
            risks = pd.DataFrame(cur.fetchall())

            cur.execute("""
                SELECT
                    shipment_id,
                    supplier_id,
                    store_id,
                    item_id,
                    latest_event_type,
                    delay_days,
                    expected_delivery_date,
                    revised_delivery_date
                FROM logistics.shipment_status
                ORDER BY latest_event_time DESC, shipment_id
            """)
            shipments = pd.DataFrame(cur.fetchall())

    return summary, alerts_summary, suppliers, risks, shipments


if st.button("Refresh dashboard"):
    load_data.clear()
    st.rerun()


try:
    summary, alert_summary, suppliers, risks, shipments = load_data()
except Exception as exc:
    st.error("Unable to load PostgreSQL dashboard data.")
    st.code(f"{type(exc).__name__}: {exc}")
    st.stop()


kpi1, kpi2, kpi3, kpi4 = st.columns(4)

kpi1.metric(
    "Total Shipments",
    summary["total_shipments"]
)

kpi2.metric(
    "Active Risk Alerts",
    alert_summary["open_alerts"]
)

kpi3.metric(
    "Resolved Alerts",
    alert_summary["resolved_alerts"]
)

kpi4.metric(
    "Suppliers",
    summary["suppliers"]
)

st.divider()

st.subheader("Supplier Performance")

st.info(
    "Delay metrics represent the current recorded delivery "
    "delay, including historical delays for delivered shipments. "
    "These are synthetic sample metrics, not verified actual "
    "carrier performance."
)

if not suppliers.empty:

    # FIX: Convert PostgreSQL Decimal values to numeric values.
    # This prevents incorrect scaling in the Streamlit chart.
    chart_data = suppliers.copy()

    chart_data["avg_delay_days"] = pd.to_numeric(
        chart_data["avg_delay_days"],
        errors="coerce",
    )

    chart_data = chart_data.set_index("supplier_id")[
        ["avg_delay_days"]
    ]

    st.bar_chart(
        chart_data,
        y="avg_delay_days",
        x_label="Supplier",
        y_label="Average delay (days)",
    )

    st.dataframe(
        suppliers,
        use_container_width=True,
        hide_index=True,
    )

else:
    st.info("No supplier records available.")

st.divider()

st.subheader("Open Shipment Risks")

if risks.empty:
    st.success("No active shipment risk alerts.")

else:
    st.dataframe(
        risks,
        use_container_width=True,
        hide_index=True,
    )

st.divider()

st.subheader("Shipment Monitoring")

if not shipments.empty:

    supplier_options = [
        "All Suppliers",
        *sorted(
            shipments["supplier_id"].dropna().unique()
        ),
    ]

    selected_supplier = st.selectbox(
        "Filter by supplier",
        supplier_options,
    )

    filtered = shipments.copy()

    if selected_supplier != "All Suppliers":
        filtered = filtered[
            filtered["supplier_id"] == selected_supplier
        ]

    st.dataframe(
        filtered,
        use_container_width=True,
        hide_index=True,
    )

else:
    st.info("No shipments available.")

st.divider()

st.subheader("Shipment Lifecycle Explorer")

st.caption(
    "Investigate the event history, current status, "
    "and risk-alert lifecycle of a shipment."
)

if not shipments.empty:

    shipment_options = sorted(
        shipments["shipment_id"].dropna().unique()
    )

    selected_shipment = st.selectbox(
        "Select a shipment",
        shipment_options,
        index=shipment_options.index("SHIP-10001")
        if "SHIP-10001" in shipment_options
        else 0,
    )

    @st.cache_data(ttl=10)
    def load_shipment_history(shipment_id):
        with get_connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:

                cur.execute(
                    """
                    SELECT
                        event_id,
                        event_type,
                        event_time,
                        delay_days,
                        expected_delivery_date,
                        revised_delivery_date,
                        kafka_offset
                    FROM logistics.shipment_events
                    WHERE shipment_id = %s
                    ORDER BY event_time, event_id
                    """,
                    (shipment_id,),
                )

                history = pd.DataFrame(cur.fetchall())

                cur.execute(
                    """
                    SELECT
                        alert_type,
                        severity,
                        status,
                        delay_days,
                        created_at,
                        resolved_at,
                        resolution_reason
                    FROM logistics.risk_alerts
                    WHERE shipment_id = %s
                    ORDER BY created_at
                    """,
                    (shipment_id,),
                )

                alert_history = pd.DataFrame(cur.fetchall())

        return history, alert_history

    if st.button("Refresh shipment history"):
        load_shipment_history.clear()
        st.rerun()

    history, alert_history = load_shipment_history(
        selected_shipment
    )

    selected_details = shipments[
        shipments["shipment_id"] == selected_shipment
    ].iloc[0]

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Latest Status",
        selected_details["latest_event_type"]
        .replace("SHIPMENT_", "")
    )

    col2.metric(
        "Recorded Delay",
        f"{selected_details['delay_days']} days"
    )

    col3.metric(
        "Events Recorded",
        len(history)
    )

    st.markdown("#### Event Timeline")

    if not history.empty:
        for _, event in history.iterrows():

            event_label = event["event_type"].replace(
                "SHIPMENT_", ""
            )

            with st.expander(
                f"{event_label} | "
                f"{event['event_time']}",
                expanded=True,
            ):
                st.write(
                    f"**Delay:** {event['delay_days']} days"
                )

                st.write(
                    "**Expected delivery:** "
                    f"{event['expected_delivery_date']}"
                )

                st.write(
                    "**Revised delivery:** "
                    f"{event['revised_delivery_date']}"
                )

                st.caption(
                    f"Kafka offset: {event['kafka_offset']}"
                )
    else:
        st.info("No event history found.")

    st.markdown("#### Alert History")

    if not alert_history.empty:
        st.dataframe(
            alert_history,
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info(
            "This shipment has no recorded high-delay alerts."
        )

else:
    st.info("No shipments available for investigation.")

st.divider()

st.caption(
    "Local development dashboard. Data is refreshed every "
    "10 seconds on rerun or by clicking Refresh dashboard."
)
