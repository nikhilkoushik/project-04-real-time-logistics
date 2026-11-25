CREATE OR REPLACE VIEW logistics.supplier_operational_metrics AS
WITH shipment_metrics AS (
    SELECT
        supplier_id,
        COUNT(*) AS total_shipments,

        COUNT(*) FILTER (
            WHERE latest_event_type = 'SHIPMENT_DELIVERED'
        ) AS delivered_shipments,

        COUNT(*) FILTER (
            WHERE latest_event_type = 'SHIPMENT_DELAYED'
        ) AS active_delayed_shipments,

        COUNT(*) FILTER (
            WHERE latest_event_type = 'SHIPMENT_DISPATCHED'
        ) AS dispatched_shipments,

        COUNT(*) FILTER (
            WHERE delay_days > 0
        ) AS shipments_with_recorded_delay,

        ROUND(
            AVG(delay_days)::numeric, 2
        ) AS avg_recorded_delay_days,

        COALESCE(
            SUM(
                CASE
                    WHEN latest_event_type = 'SHIPMENT_DELAYED'
                    THEN delay_days * quantity
                    ELSE 0
                END
            ), 0
        ) AS delay_weighted_units

    FROM logistics.shipment_status
    GROUP BY supplier_id
),
alert_metrics AS (
    SELECT
        supplier_id,

        COUNT(*) FILTER (
            WHERE status = 'OPEN'
        ) AS open_risk_alerts,

        COUNT(*) FILTER (
            WHERE status = 'RESOLVED'
        ) AS resolved_risk_alerts

    FROM logistics.risk_alerts
    GROUP BY supplier_id
)
SELECT
    s.*,

    COALESCE(
        a.open_risk_alerts, 0
    ) AS open_risk_alerts,

    COALESCE(
        a.resolved_risk_alerts, 0
    ) AS resolved_risk_alerts,

    ROUND(
        100.0 * s.active_delayed_shipments
        / NULLIF(s.total_shipments, 0), 2
    ) AS active_delay_pct,

    ROUND(
        100.0 * s.shipments_with_recorded_delay
        / NULLIF(s.total_shipments, 0), 2
    ) AS recorded_delay_pct

FROM shipment_metrics s
LEFT JOIN alert_metrics a
    ON s.supplier_id = a.supplier_id;
