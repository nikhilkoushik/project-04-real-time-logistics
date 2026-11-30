-- PROJECT 4: REPEATABLE DATABRICKS LAKEHOUSE PIPELINE
-- Source: manually uploaded synthetic shipment snapshot

CREATE OR REPLACE TABLE workspace.default.shipments_silver
USING DELTA
AS
SELECT
    shipment_id,
    purchase_order_id,
    supplier_id,
    store_id,
    item_id,
    TRY_CAST(quantity AS BIGINT) AS quantity,
    latest_event_type,
    TRY_CAST(latest_event_time AS TIMESTAMP) AS latest_event_time,
    TRY_CAST(expected_delivery_date AS DATE)
        AS expected_delivery_date,
    TRY_CAST(revised_delivery_date AS DATE)
        AS revised_delivery_date,
    TRY_CAST(delay_days AS INT) AS delay_days
FROM workspace.default.shipments_databricks
WHERE shipment_id IS NOT NULL
    AND supplier_id IS NOT NULL
    AND TRY_CAST(quantity AS BIGINT) > 0
    AND TRY_CAST(delay_days AS INT) >= 0
    AND latest_event_type IN (
        'SHIPMENT_DISPATCHED',
        'SHIPMENT_DELAYED',
        'SHIPMENT_DELIVERED'
    )
    AND TRY_CAST(latest_event_time AS TIMESTAMP) IS NOT NULL
    AND TRY_CAST(expected_delivery_date AS DATE) IS NOT NULL
    AND TRY_CAST(revised_delivery_date AS DATE) IS NOT NULL;

CREATE OR REPLACE TABLE workspace.default.supplier_risk_gold
USING DELTA
AS
SELECT
    supplier_id,
    COUNT(*) AS total_shipments,
    COUNT_IF(latest_event_type = 'SHIPMENT_DELAYED')
        AS active_delayed_shipments,
    COUNT_IF(latest_event_type = 'SHIPMENT_DELIVERED')
        AS delivered_shipments,
    COUNT_IF(latest_event_type = 'SHIPMENT_DISPATCHED')
        AS dispatched_shipments,
    COALESCE(
        SUM(
            CASE
                WHEN latest_event_type = 'SHIPMENT_DELAYED'
                THEN quantity * delay_days
                ELSE 0
            END
        ), 0
    ) AS delay_weighted_units,
    ROUND(AVG(delay_days), 2)
        AS avg_recorded_delay_days,
    ROUND(
        100.0 * COUNT_IF(
            latest_event_type = 'SHIPMENT_DELAYED'
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS active_delay_pct
FROM workspace.default.shipments_silver
GROUP BY supplier_id;
