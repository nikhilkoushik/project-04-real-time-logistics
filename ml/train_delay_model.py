"""
Project 04 — Synthetic Shipment Delay Prediction

Train and compare:
1. Majority-class baseline
2. Logistic Regression
3. Random Forest

Log experiments, metrics, and trained models to MLflow.
"""

from pathlib import Path

import mlflow
import mlflow.sklearn
import pandas as pd

from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    precision_score,
    recall_score,
    f1_score,
    roc_auc_score,
    confusion_matrix,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_PATH = (
    PROJECT_ROOT
    / "data/processed/ml_training_synthetic.csv"
)

TRACKING_DB = PROJECT_ROOT / "mlflow.db"

mlflow.set_tracking_uri(
    f"sqlite:///{TRACKING_DB}"
)

mlflow.set_experiment(
    "Project04_Shipment_Delay_Prediction"
)


def main():

    df = pd.read_csv(
        DATA_PATH,
        parse_dates=["dispatch_date"]
    )

    df = df.sort_values(
        ["dispatch_date", "shipment_id"]
    ).reset_index(drop=True)

    feature_columns = [
        "supplier_id",
        "quantity",
        "planned_lead_days",
        "dispatch_weekday",
    ]

    target = "delayed"

    # Chronological split: earlier shipments train,
    # later shipments test.
    split_index = int(len(df) * 0.8)

    train_df = df.iloc[:split_index]
    test_df = df.iloc[split_index:]

    X_train = train_df[feature_columns]
    X_test = test_df[feature_columns]

    y_train = train_df[target]
    y_test = test_df[target]

    print("\n=== DATASET ===")
    print(f"Total records: {len(df)}")
    print(f"Training records: {len(X_train)}")
    print(f"Testing records: {len(X_test)}")
    print(
        f"Training delay rate: "
        f"{y_train.mean():.2%}"
    )
    print(
        f"Testing delay rate: "
        f"{y_test.mean():.2%}"
    )

    categorical_features = [
        "supplier_id"
    ]

    numeric_features = [
        "quantity",
        "planned_lead_days",
        "dispatch_weekday",
    ]

    def make_preprocessor():
        return ColumnTransformer(
            transformers=[
                (
                    "supplier",
                    OneHotEncoder(
                        handle_unknown="ignore"
                    ),
                    categorical_features,
                ),
                (
                    "numeric",
                    StandardScaler(),
                    numeric_features,
                ),
            ]
        )

    models = {
        "Majority_Class_Baseline": DummyClassifier(
            strategy="prior"
        ),
        "Logistic_Regression": LogisticRegression(
            max_iter=1000,
            random_state=42,
        ),
        "Random_Forest": RandomForestClassifier(
            n_estimators=100,
            max_depth=6,
            min_samples_leaf=5,
            random_state=42,
            n_jobs=2,
        ),
    }

    results = []

    for model_name, estimator in models.items():

        print(f"\n=== TRAINING: {model_name} ===")

        pipeline = Pipeline(
            steps=[
                (
                    "preprocessor",
                    make_preprocessor(),
                ),
                (
                    "classifier",
                    estimator,
                ),
            ]
        )

        with mlflow.start_run(
            run_name=model_name
        ) as run:

            mlflow.set_tags({
                "project": "project04",
                "data_source": "synthetic",
                "model_purpose": "delay_risk_prototype",
                "validation": "chronological_holdout",
            })

            mlflow.log_params({
                "model_type": model_name,
                "random_seed": 42,
                "train_size": len(X_train),
                "test_size": len(X_test),
                "feature_count": len(feature_columns),
                "dataset_type": "synthetic",
            })

            pipeline.fit(
                X_train,
                y_train
            )

            predictions = pipeline.predict(
                X_test
            )

            probabilities = (
                pipeline.predict_proba(X_test)[:, 1]
            )

            metrics = {
                "accuracy": accuracy_score(
                    y_test, predictions
                ),
                "precision": precision_score(
                    y_test,
                    predictions,
                    zero_division=0,
                ),
                "recall": recall_score(
                    y_test,
                    predictions,
                    zero_division=0,
                ),
                "f1_score": f1_score(
                    y_test,
                    predictions,
                    zero_division=0,
                ),
                "roc_auc": roc_auc_score(
                    y_test,
                    probabilities,
                ),
            }

            mlflow.log_metrics(metrics)

            cm = confusion_matrix(
                y_test,
                predictions,
                labels=[0, 1],
            )

            mlflow.log_dict(
                {
                    "true_negative": int(cm[0, 0]),
                    "false_positive": int(cm[0, 1]),
                    "false_negative": int(cm[1, 0]),
                    "true_positive": int(cm[1, 1]),
                },
                "evaluation/confusion_matrix.json",
            )

            mlflow.log_dict(
                {
                    "features": feature_columns,
                    "target": target,
                    "dataset": str(DATA_PATH.name),
                    "warning": (
                        "Synthetic proof of concept only. "
                        "Not validated on real shipment outcomes."
                    ),
                },
                "evaluation/dataset_information.json",
            )

            if model_name != "Majority_Class_Baseline":
                mlflow.sklearn.log_model(
                    sk_model=pipeline,
                    name="shipment_delay_model",
                    input_example=X_train.head(3),
                    skops_trusted_types=(
                        ["sklearn.tree._tree.Tree"]
                        if model_name == "Random_Forest"
                        else None
                    ),
                )

            print(
                f"Run ID: {run.info.run_id}"
            )

            for metric, value in metrics.items():
                print(
                    f"{metric}: {value:.4f}"
                )

            results.append({
                "model": model_name,
                **metrics,
            })

    results_df = pd.DataFrame(
        results
    ).sort_values(
        "f1_score",
        ascending=False
    )

    print("\n=== MODEL COMPARISON ===")

    print(
        results_df.to_string(
            index=False,
            float_format=lambda x: f"{x:.4f}",
        )
    )

    print("\nSUCCESS: MLflow experiments completed")
    print(
        "Experiment: "
        "Project04_Shipment_Delay_Prediction"
    )
    print(
        "Tracking database: "
        f"{TRACKING_DB}"
    )
    print(
        "NOTE: Results are synthetic, "
        "not real-world validation."
    )


if __name__ == "__main__":
    main()
