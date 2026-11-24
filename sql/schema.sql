CREATE SCHEMA IF NOT EXISTS logistics;

CREATE TABLE IF NOT EXISTS logistics.shipment_events (
    event_id TEXT PRIMARY KEY,
    schema_version TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    shipment_id TEXT NOT NULL,
    purchase_order_id TEXT NOT NULL,
    supplier_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    expected_delivery_date DATE NOT NULL,
    revised_delivery_date DATE NOT NULL,
    delay_days INTEGER NOT NULL CHECK (delay_days >= 0),
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_shipment_events_shipment
ON logistics.shipment_events (shipment_id, event_time DESC);

CREATE TABLE IF NOT EXISTS logistics.shipment_status (
    shipment_id TEXT PRIMARY KEY,
    purchase_order_id TEXT NOT NULL,
    supplier_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    latest_event_id TEXT NOT NULL
        REFERENCES logistics.shipment_events(event_id),
    latest_event_type TEXT NOT NULL,
    latest_event_time TIMESTAMPTZ NOT NULL,
    expected_delivery_date DATE NOT NULL,
    revised_delivery_date DATE NOT NULL,
    delay_days INTEGER NOT NULL CHECK (delay_days >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS logistics.risk_alerts (
    alert_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE
        REFERENCES logistics.shipment_events(event_id),
    shipment_id TEXT NOT NULL,
    supplier_id TEXT NOT NULL,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    delay_days INTEGER NOT NULL CHECK (delay_days >= 0),
    status TEXT NOT NULL DEFAULT 'OPEN',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
