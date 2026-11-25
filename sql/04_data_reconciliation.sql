WITH event_checks AS (
    SELECT
        COUNT(*) AS total_events,
        COUNT(DISTINCT event_id) AS unique_event_ids,
        COUNT(DISTINCT (
            kafka_topic,
            kafka_partition,
            kafka_offset
        )) AS unique_kafka_positions,
        MIN(kafka_offset) FILTER (
            WHERE kafka_topic = 'logistics.shipment.events.v1'
              AND kafka_partition = 0
        ) AS first_offset,
        MAX(kafka_offset) FILTER (
            WHERE kafka_topic = 'logistics.shipment.events.v1'
              AND kafka_partition = 0
        ) AS last_offset
    FROM logistics.shipment_events
),
missing_offsets AS (
    SELECT COUNT(*) AS missing_count
    FROM generate_series(
        0,
        (
            SELECT COALESCE(MAX(kafka_offset), -1)
            FROM logistics.shipment_events
            WHERE kafka_topic = 'logistics.shipment.events.v1'
              AND kafka_partition = 0
        )
    ) AS expected(offset_number)
    LEFT JOIN logistics.shipment_events e
        ON e.kafka_topic = 'logistics.shipment.events.v1'
       AND e.kafka_partition = 0
       AND e.kafka_offset = expected.offset_number
    WHERE e.event_id IS NULL
),
alert_checks AS (
    SELECT
        COUNT(*) FILTER (
            WHERE a.status = 'OPEN'
        ) AS open_alerts,
        COUNT(*) FILTER (
            WHERE a.status = 'RESOLVED'
        ) AS resolved_alerts,
        COUNT(*) FILTER (
            WHERE a.status = 'RESOLVED'
              AND (
                  a.resolved_at IS NULL
                  OR a.resolution_event_id IS NULL
              )
        ) AS invalid_resolutions
    FROM logistics.risk_alerts a
),
status_checks AS (
    SELECT COUNT(*) AS invalid_latest_events
    FROM logistics.shipment_status s
    LEFT JOIN logistics.shipment_events e
        ON s.latest_event_id = e.event_id
    WHERE e.event_id IS NULL
)
SELECT
    e.total_events,
    e.unique_event_ids,
    e.unique_kafka_positions,
    e.first_offset,
    e.last_offset,
    m.missing_count AS missing_offsets,
    a.open_alerts,
    a.resolved_alerts,
    a.invalid_resolutions,
    s.invalid_latest_events
FROM event_checks e
CROSS JOIN missing_offsets m
CROSS JOIN alert_checks a
CROSS JOIN status_checks s;
