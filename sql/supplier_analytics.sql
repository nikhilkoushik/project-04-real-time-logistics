CREATE OR REPLACE VIEW logistics.supplier_performance AS
SELECT
    supplier_id,
    COUNT(*) AS total_shipments,
    COUNT(*) FILTER (
        WHERE delay_days > 0
    ) AS delayed_shipments,
    COUNT(*) FILTER (
        WHERE delay_days >= 5
    ) AS high_delay_shipments,
    ROUND(AVG(delay_days)::numeric, 2) AS avg_delay_days,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE delay_days > 0)
        / NULLIF(COUNT(*), 0),
        2
    ) AS delayed_shipment_pct,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE delay_days >= 5)
        / NULLIF(COUNT(*), 0),
        2
    ) AS high_delay_pct
FROM logistics.shipment_status
GROUP BY supplier_id;

CREATE OR REPLACE VIEW logistics.open_risk_alerts AS
SELECT
    a.alert_id,
    a.shipment_id,
    a.supplier_id,
    s.store_id,
    s.item_id,
    s.quantity,
    s.expected_delivery_date,
    s.revised_delivery_date,
    a.delay_days,
    a.severity,
    a.status,
    a.created_at
FROM logistics.risk_alerts a
JOIN logistics.shipment_status s
    ON a.shipment_id = s.shipment_id
WHERE a.status = 'OPEN'
  AND s.latest_event_type <> 'SHIPMENT_DELIVERED';
