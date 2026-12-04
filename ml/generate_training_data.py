"""
Generate a reproducible synthetic shipment training dataset.

This dataset is for ML experimentation only.
It does not represent observed real-world delivery outcomes.
"""

import csv
import math
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 42
RECORDS = 1200

random.seed(SEED)

OUTPUT = Path("data/processed/ml_training_synthetic.csv")
OUTPUT.parent.mkdir(parents=True, exist_ok=True)

SUPPLIER_RISK = {
    "SUP-001": -0.45,
    "SUP-002": -0.25,
    "SUP-003": 0.05,
    "SUP-004": 0.50,
    "SUP-005": 0.30,
}

start_date = date(2025, 1, 1)

rows = []

for i in range(RECORDS):
    supplier = random.choice(list(SUPPLIER_RISK))
    quantity = random.randint(20, 500)
    planned_lead_days = random.randint(2, 14)

    dispatch_date = start_date + timedelta(days=i // 3)
    dispatch_weekday = dispatch_date.weekday()

    # Synthetic probability model using dispatch-time features.
    score = (
        -0.30
        + SUPPLIER_RISK[supplier]
        + 0.0015 * (quantity - 250)
        - 0.09 * (planned_lead_days - 7)
        + 0.25 * (dispatch_weekday >= 5)
    )

    probability = 1 / (1 + math.exp(-score))

    # Random outcome creates imperfect, non-deterministic labels.
    delayed = int(random.random() < probability)

    rows.append({
        "shipment_id": f"ML-SHIP-{i + 1:05d}",
        "dispatch_date": dispatch_date.isoformat(),
        "supplier_id": supplier,
        "quantity": quantity,
        "planned_lead_days": planned_lead_days,
        "dispatch_weekday": dispatch_weekday,
        "delayed": delayed,
    })

with OUTPUT.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

delayed_count = sum(row["delayed"] for row in rows)

print("SUCCESS: Synthetic ML dataset created")
print(f"File: {OUTPUT}")
print(f"Total shipments: {len(rows)}")
print(f"Delayed shipments: {delayed_count}")
print(f"On-time shipments: {len(rows) - delayed_count}")
print("Random seed: 42")
print("Source: Synthetic simulation, not actual shipment outcomes")
