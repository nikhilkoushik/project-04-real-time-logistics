"""
Project 04 — Predictive Shipment Delay Risk

Loads a previously trained Logistic Regression model
from local MLflow tracking.

Synthetic proof of concept only.
"""

from pathlib import Path

import mlflow
import mlflow.sklearn
import pandas as pd
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parents[1]

MODEL_RUN_ID = "cd9c838a2cd245a8be83ee80d5e4bb9a"

WEEKDAYS = {
    "Monday": 0,
    "Tuesday": 1,
    "Wednesday": 2,
    "Thursday": 3,
    "Friday": 4,
    "Saturday": 5,
    "Sunday": 6,
}


@st.cache_resource(show_spinner="Loading prediction model...")
def load_prediction_model():
    tracking_db = PROJECT_ROOT / "mlflow.db"

    if not tracking_db.exists():
        raise FileNotFoundError(
            "MLflow database not found: "
            f"{tracking_db}"
        )

    mlflow.set_tracking_uri(
        f"sqlite:///{tracking_db}"
    )

    model_uri = (
        f"runs:/{MODEL_RUN_ID}/shipment_delay_model"
    )

    return mlflow.sklearn.load_model(model_uri)


def render_predictive_risk():

    st.divider()

    st.subheader("🤖 Predictive Shipment Delay Risk")

    st.caption(
        "Machine learning prototype powered by "
        "scikit-learn and MLflow."
    )

    st.warning(
        "Demo model trained on synthetic shipment data. "
        "Predictions are experimental and should not "
        "be used for operational decisions."
    )

    with st.form("shipment_risk_prediction_form"):

        col1, col2 = st.columns(2)

        with col1:
            supplier_id = st.selectbox(
                "Supplier",
                [
                    "SUP-001",
                    "SUP-002",
                    "SUP-003",
                    "SUP-004",
                    "SUP-005",
                ],
            )

            quantity = st.number_input(
                "Shipment quantity",
                min_value=1,
                max_value=10000,
                value=120,
                step=1,
            )

        with col2:
            planned_lead_days = st.number_input(
                "Planned lead time (days)",
                min_value=1,
                max_value=365,
                value=7,
                step=1,
            )

            dispatch_day = st.selectbox(
                "Dispatch day",
                list(WEEKDAYS.keys()),
            )

        submitted = st.form_submit_button(
            "Predict Delay Risk",
            use_container_width=True,
        )

    if submitted:

        if quantity > 500 or not (
            2 <= planned_lead_days <= 14
        ):
            st.warning(
                "One or more inputs are outside "
                "the training-data range "
                "(quantity: 20–500; lead time: 2–14 days). "
                "The prediction may be unreliable."
            )

        elif quantity < 20:
            st.warning(
                "Quantity is below the training-data "
                "range of 20–500. Interpret cautiously."
            )

        inputs = pd.DataFrame([
            {
                "supplier_id": supplier_id,
                "quantity": int(quantity),
                "planned_lead_days": int(
                    planned_lead_days
                ),
                "dispatch_weekday": WEEKDAYS[
                    dispatch_day
                ],
            }
        ])

        try:
            model = load_prediction_model()

            probability = float(
                model.predict_proba(inputs)[0, 1]
            )

        except Exception as exc:
            st.error(
                "Unable to load or run the MLflow model."
            )
            st.exception(exc)
            return

        st.markdown("### Prediction Results")

        result_col1, result_col2 = st.columns(2)

        with result_col1:
            st.metric(
                "Estimated Delay Probability",
                f"{probability:.2%}",
            )

        if probability < 0.30:
            risk_level = "Low"
        elif probability < 0.60:
            risk_level = "Moderate"
        else:
            risk_level = "High"

        with result_col2:
            st.metric(
                "Illustrative Risk Category",
                risk_level,
            )

        st.progress(
            min(max(probability, 0.0), 1.0)
        )

        st.caption(
            "Risk bands are illustrative: "
            "Low <30%, Moderate 30–60%, "
            "High ≥60%. They are not "
            "business-calibrated thresholds."
        )

        st.info(
            f"Supplier {supplier_id} | "
            f"Quantity: {quantity} | "
            f"Lead time: {planned_lead_days} days | "
            f"Dispatch: {dispatch_day}"
        )

        st.caption(
            "Model: Logistic Regression | "
            "Tracking: MLflow | "
            "Training source: synthetic | "
            "Validation: prototype only"
        )
