"""
Test the Logistic Regression model saved in MLflow.
Synthetic proof-of-concept predictions only.
"""

from pathlib import Path

import mlflow
import mlflow.sklearn
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]

mlflow.set_tracking_uri(
    f"sqlite:///{PROJECT_ROOT / 'mlflow.db'}"
)

RUN_ID = "cd9c838a2cd245a8be83ee80d5e4bb9a"

print("Loading Logistic Regression from MLflow...")

model = mlflow.sklearn.load_model(
    f"runs:/{RUN_ID}/shipment_delay_model"
)

shipments = pd.DataFrame([
    {
        "supplier_id": "SUP-001",
        "quantity": 120,
        "planned_lead_days": 10,
        "dispatch_weekday": 1,
    },
    {
        "supplier_id": "SUP-004",
        "quantity": 450,
        "planned_lead_days": 3,
        "dispatch_weekday": 5,
    },
])

predictions = model.predict(shipments)

probabilities = model.predict_proba(shipments)[:, 1]

print("\n=== SHIPMENT DELAY PREDICTIONS ===")

for index, row in shipments.iterrows():
    print(f"\nShipment {index + 1}")
    print(f"Supplier: {row['supplier_id']}")
    print(f"Quantity: {row['quantity']}")
    print(f"Planned lead time: {row['planned_lead_days']} days")
    print(f"Delay probability: {probabilities[index]:.2%}")
    print(
        "Predicted outcome:",
        "DELAYED" if predictions[index] == 1 else "ON TIME",
    )

print("\nSUCCESS: Saved MLflow model loaded and tested")
print("NOTE: Predictions are based on synthetic training data")
