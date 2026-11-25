BEGIN;

ALTER TABLE logistics.risk_alerts
ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ;

ALTER TABLE logistics.risk_alerts
ADD COLUMN IF NOT EXISTS resolution_event_id TEXT
REFERENCES logistics.shipment_events(event_id);

ALTER TABLE logistics.risk_alerts
ADD COLUMN IF NOT EXISTS resolution_reason TEXT;

CREATE INDEX IF NOT EXISTS idx_risk_alerts_shipment_status
ON logistics.risk_alerts (shipment_id, status);

COMMIT;
