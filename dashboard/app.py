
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


# --------------------------------------------------
# DATABASE QUERIES
# --------------------------------------------------

@st.cache_data(ttl=10)
def load_data():

    with get_connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:

            cur.execute("""
                SELECT
                    COUNT(*) AS total_shipments,
                    COUNT(DISTINCT supplier_id) AS suppliers,
                    COUNT(*) FILTER (
                        WHERE latest_event_type =
                            'SHIPMENT_DELIVERED'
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
            alert_summary = cur.fetchone()

            cur.execute("""
                SELECT *
                FROM logistics.supplier_performance
                ORDER BY avg_delay_days DESC
            """)
            supplier_history = pd.DataFrame(
                cur.fetchall()
            )

            cur.execute("""
                SELECT *
                FROM logistics.supplier_operational_metrics
                ORDER BY
                    open_risk_alerts DESC,
                    delay_weighted_units DESC
            """)
            supplier_operations = pd.DataFrame(
                cur.fetchall()
            )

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

    return (
        summary,
        alert_summary,
        supplier_history,
        supplier_operations,
        risks,
        shipments,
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

            alert_history = pd.DataFrame(
                cur.fetchall()
            )

    return history, alert_history


# --------------------------------------------------
# REFRESH DATA
# --------------------------------------------------

if st.button("🔄 Refresh Dashboard"):
    load_data.clear()
    load_shipment_history.clear()
    st.rerun()


try:
    (
        summary,
        alert_summary,
        supplier_history,
        supplier_operations,
        risks,
        shipments,
    ) = load_data()

except Exception as exc:
    st.error("Unable to load PostgreSQL dashboard data.")
    st.code(f"{type(exc).__name__}: {exc}")
    st.stop()


# --------------------------------------------------
# EXECUTIVE OVERVIEW
# --------------------------------------------------

st.subheader("Executive Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Total Shipments",
    summary["total_shipments"],
)

col2.metric(
    "Active Risk Alerts",
    alert_summary["open_alerts"],
)

col3.metric(
    "Resolved Alerts",
    alert_summary["resolved_alerts"],
)

col4.metric(
    "Suppliers",
    summary["suppliers"],
)

st.divider()


# --------------------------------------------------
# SUPPLIER RISK INTELLIGENCE
# --------------------------------------------------

st.subheader("Supplier Risk Intelligence")

st.caption(
    "Operational risk metrics based on each shipment's "
    "latest recorded status."
)

if not supplier_operations.empty:

    operations = supplier_operations.copy()

    numeric_columns = [
        "total_shipments",
        "delivered_shipments",
        "active_delayed_shipments",
        "dispatched_shipments",
        "open_risk_alerts",
        "resolved_risk_alerts",
        "delay_weighted_units",
        "active_delay_pct",
        "recorded_delay_pct",
        "avg_recorded_delay_days",
    ]

    for column in numeric_columns:
        operations[column] = pd.to_numeric(
            operations[column],
            errors="coerce",
        )

    active_delays = int(
        operations["active_delayed_shipments"].sum()
    )

    weighted_exposure = int(
        operations["delay_weighted_units"].sum()
    )

    delivered_count = int(
        operations["delivered_shipments"].sum()
    )

    dispatched_count = int(
        operations["dispatched_shipments"].sum()
    )

    op1, op2, op3, op4 = st.columns(4)

    op1.metric(
        "Active Delayed Shipments",
        active_delays,
    )

    op2.metric(
        "Delay-Weighted Units",
        f"{weighted_exposure:,}",
    )

    op3.metric(
        "Delivered Shipments",
        delivered_count,
    )

    op4.metric(
        "Dispatched Shipments",
        dispatched_count,
    )

    st.info(
        "Delay-weighted units = reported delay days × "
        "shipment quantity for currently delayed shipments. "
        "This is a prioritization proxy, not a financial "
        "loss estimate."
    )

    st.markdown("#### Supplier Risk Ranking")

    ranking = operations.sort_values(
        by=[
            "open_risk_alerts",
            "delay_weighted_units",
        ],
        ascending=[False, False],
    ).reset_index(drop=True)

    ranking.insert(
        0,
        "priority_rank",
        range(1, len(ranking) + 1),
    )

    ranking_display = ranking[
        [
            "priority_rank",
            "supplier_id",
            "open_risk_alerts",
            "active_delayed_shipments",
            "delay_weighted_units",
            "active_delay_pct",
        ]
    ].copy()

    st.dataframe(
        ranking_display,
        use_container_width=True,
        hide_index=True,
        column_config={
            "priority_rank": "Rank",
            "supplier_id": "Supplier",
            "open_risk_alerts": "Open Alerts",
            "active_delayed_shipments": "Active Delays",
            "delay_weighted_units": "Weighted Exposure",
            "active_delay_pct": st.column_config.NumberColumn(
                "Active Delay %",
                format="%.2f%%",
            ),
        },
    )

    st.caption(
        "Ranking prioritizes the number of open alerts, "
        "then delay-weighted units. These are synthetic "
        "operational metrics."
    )

    st.markdown("#### Active Delay Exposure by Supplier")

    exposure_chart = operations[
        [
            "supplier_id",
            "delay_weighted_units",
        ]
    ].sort_values(
        "delay_weighted_units",
        ascending=False,
    )

    exposure_chart = exposure_chart.set_index(
        "supplier_id"
    )

    st.bar_chart(
        exposure_chart,
        y="delay_weighted_units",
        x_label="Supplier",
        y_label="Delay-weighted units",
    )

    st.markdown("#### Supplier Operational Drill-Down")

    selected_supplier_ops = st.selectbox(
        "Select supplier for detailed analysis",
        sorted(operations["supplier_id"].unique()),
        key="operational_supplier",
    )

    supplier_detail = operations.loc[
        operations["supplier_id"] == selected_supplier_ops
    ].iloc[0]

    d1, d2, d3, d4 = st.columns(4)

    d1.metric(
        "Total Shipments",
        int(supplier_detail["total_shipments"]),
    )

    d2.metric(
        "Active Delays",
        int(
            supplier_detail["active_delayed_shipments"]
        ),
    )

    d3.metric(
        "Open Alerts",
        int(supplier_detail["open_risk_alerts"]),
    )

    d4.metric(
        "Resolved Alerts",
        int(supplier_detail["resolved_risk_alerts"]),
    )

    st.dataframe(
        operations[
            operations["supplier_id"] ==
            selected_supplier_ops
        ],
        use_container_width=True,
        hide_index=True,
    )

else:
    st.info("No supplier operational metrics available.")

st.divider()


# --------------------------------------------------
# HISTORICAL SUPPLIER PERFORMANCE
# --------------------------------------------------

st.subheader("Historical Supplier Performance")

st.caption(
    "Recorded delivery delays, including historical "
    "delays for shipments that have since been delivered."
)

if not supplier_history.empty:

    chart_data = supplier_history.copy()

    chart_data["avg_delay_days"] = pd.to_numeric(
        chart_data["avg_delay_days"],
        errors="coerce",
    )

    chart_data = chart_data.set_index(
        "supplier_id"
    )[["avg_delay_days"]]

    st.bar_chart(
        chart_data,
        y="avg_delay_days",
        x_label="Supplier",
        y_label="Average recorded delay (days)",
    )

    st.dataframe(
        supplier_history,
        use_container_width=True,
        hide_index=True,
    )

else:
    st.info("No historical supplier data available.")

st.divider()


# --------------------------------------------------
# ACTIVE SHIPMENT RISKS
# --------------------------------------------------

st.subheader("Active Shipment Risks")

if risks.empty:

    st.success("No active high-delay risk alerts.")

else:

    st.warning(
        f"{len(risks)} active risk alerts require review."
    )

    st.dataframe(
        risks,
        use_container_width=True,
        hide_index=True,
    )

st.divider()


# --------------------------------------------------
# SHIPMENT MONITORING
# --------------------------------------------------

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
        key="monitoring_supplier",
    )

    status_options = [
        "All Statuses",
        *sorted(
            shipments["latest_event_type"]
            .dropna()
            .unique()
        ),
    ]

    selected_status = st.selectbox(
        "Filter by shipment status",
        status_options,
    )

    filtered = shipments.copy()

    if selected_supplier != "All Suppliers":
        filtered = filtered[
            filtered["supplier_id"] == selected_supplier
        ]

    if selected_status != "All Statuses":
        filtered = filtered[
            filtered["latest_event_type"] ==
            selected_status
        ]

    st.caption(
        f"{len(filtered)} shipments match the filters."
    )

    st.dataframe(
        filtered,
        use_container_width=True,
        hide_index=True,
    )

else:
    st.info("No shipment records available.")

st.divider()


# --------------------------------------------------
# SHIPMENT LIFECYCLE EXPLORER
# --------------------------------------------------

st.subheader("Shipment Lifecycle Explorer")

st.caption(
    "Inspect historical shipment events and alert "
    "resolution details."
)

if not shipments.empty:

    shipment_options = sorted(
        shipments["shipment_id"].dropna().unique()
    )

    default_index = (
        shipment_options.index("SHIP-10001")
        if "SHIP-10001" in shipment_options
        else 0
    )

    selected_shipment = st.selectbox(
        "Select a shipment",
        shipment_options,
        index=default_index,
        key="lifecycle_shipment",
    )

    if st.button("Refresh Shipment History"):
        load_shipment_history.clear()
        st.rerun()

    history, alert_history = load_shipment_history(
        selected_shipment
    )

    selected_details = shipments[
        shipments["shipment_id"] ==
        selected_shipment
    ].iloc[0]

    h1, h2, h3 = st.columns(3)

    h1.metric(
        "Latest Status",
        selected_details["latest_event_type"].replace(
            "SHIPMENT_", ""
        ),
    )

    h2.metric(
        "Recorded Delay",
        f"{selected_details['delay_days']} days",
    )

    h3.metric(
        "Events Recorded",
        len(history),
    )

    st.markdown("#### Event Timeline")

    if not history.empty:

        for _, event in history.iterrows():

            event_label = event["event_type"].replace(
                "SHIPMENT_", ""
            )

            with st.expander(
                f"{event_label} | {event['event_time']}",
                expanded=True,
            ):

                st.write(
                    f"**Event Type:** {event['event_type']}"
                )

                st.write(
                    f"**Recorded Delay:** "
                    f"{event['delay_days']} days"
                )

                st.write(
                    "**Expected Delivery:** "
                    f"{event['expected_delivery_date']}"
                )

                st.write(
                    "**Revised Delivery:** "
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
            "This shipment has no recorded "
            "high-delay alerts."
        )

else:
    st.info("No shipments available for investigation.")


from predictive_risk import render_predictive_risk

render_predictive_risk()


# --------------------------------------------------
# FOOTER
# --------------------------------------------------

st.divider()

st.caption(
    "Supply Chain Control Tower | "
    "Local development environment | "
    "Synthetic shipment events"
)

st.caption(
    "Dashboard data is cached for up to 10 seconds. "
    "Use Refresh Dashboard to reload PostgreSQL data. "
    "Business event timestamps may differ from "
    "system processing timestamps."
)
