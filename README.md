# 🚚 Real-Time Supply Chain Intelligence Platform

**Event-driven logistics analytics · data engineering · MLOps · supply chain monitoring**

A portfolio-grade engineering prototype that connects **Kafka event streaming**, **PostgreSQL shipment lifecycle management**, **PySpark supplier analytics**, **Databricks Delta Lake transformations**, **Airflow data-quality monitoring**, **MLflow experiment tracking**, and a **Streamlit Supply Chain Control Tower**.

> **Scope:** Synthetic logistics data and local development services. The delay-prediction model is an illustrative prototype, **not** validated for production or real-world operational decisions.

<!-- portfolio-gallery -->
## Dashboard screenshots

These screenshots show the local Streamlit Supply Chain Control Tower using synthetic logistics data.

### Executive overview
![Executive KPIs: shipments, open and resolved alerts, suppliers](docs/screenshots/executive_overview.png)

### Supplier risk intelligence
![Supplier risk ranking and delay-weighted exposure](docs/screenshots/supplier_risk.png)

### Historical supplier performance
![Supplier drill-down and historical delay metrics](docs/screenshots/historical_performance.png)

### Experimental predictive delay risk
![Synthetic machine-learning delay risk interface](docs/screenshots/predictive_risk.png)

> The delay prediction is a synthetic proof of concept, not a production-validated forecast.

## Business problem

Supply chain analysts need to identify delayed shipments, understand which suppliers carry the most operational exposure, and trace risk alerts through resolution. Disconnected event records and reports can make it difficult to reconcile the latest shipment state with historical events.

This project demonstrates a coherent approach to capturing shipment events, maintaining transactional state, validating the pipeline, computing supplier-level KPIs, and presenting results through an interactive dashboard.

## Architecture

```mermaid
flowchart TD
    P["Synthetic shipment producers"] --> K["Apache Kafka topic"]
    K --> C["Python consumer + Pydantic validation"]
    C --> DB[("PostgreSQL: events, status, alerts")]
    DB --> S["PySpark supplier analytics"]
    DB --> ST["Streamlit Control Tower"]
    DB --> X["Local CSV snapshot export"]
    X -->|"Manual upload"| B["Databricks Bronze Delta"]
    B --> SI["Databricks Silver Delta"]
    SI --> G["Databricks Gold supplier metrics"]
    J["Databricks Job / active table-update trigger"] --> SI
    DB --> A["Airflow quality-monitoring DAG"]
    T["Separate synthetic ML dataset"] --> SK["scikit-learn: baseline, LR, RF"]
    SK --> M["MLflow experiment tracking + artifacts"]
    M --> L["Saved Logistic Regression model"]
    L --> ST
```

**Boundaries:** The Databricks Bronze upload remains manual; the Airflow DAG checks PostgreSQL quality rather than orchestrating all services. The ML training dataset is separate from operational shipment records.

## Tech stack

| Concern | Tools |
|---|---|
| Event ingestion | Apache Kafka 3.9.1, Python producers and consumer, Docker Compose |
| Data integrity | Pydantic, PostgreSQL, transactional persistence, Pytest |
| Operational data | PostgreSQL; `logistics.shipment_events`, `shipment_status`, `risk_alerts` |
| Analytics | SQL, PySpark 3.5.8, Spark JDBC |
| Lakehouse | Databricks, Delta Lake, Bronze–Silver–Gold |
| Orchestration | Apache Airflow 3.4.0 |
| ML and tracking | scikit-learn, pandas, MLflow 3.18.0 |
| Application | Streamlit |
| Development | Git, GitHub, macOS, Python 3.12, Java 17 |

## Verified results

A completed local synthetic workload and reconciliation test yielded:

| Metric | Verified snapshot |
|---|---:|
| Kafka events / persisted shipment events | 648 |
| Unique shipments | 284 |
| Suppliers | 5 |
| Open risk alerts | 89 |
| Resolved risk alerts | 48 |
| Missing Kafka offsets | 0 |
| Kafka consumer lag | 0 |
| Databricks Bronze rows | 284 |
| Databricks Silver rows | 284 |
| Databricks Gold supplier rows | 5 |

These counts are **historical test results**, not a claim of a continuously running production deployment.

### Event-processing reliability

- Retains immutable shipment event history and a latest-state shipment table.
- Applies schema validation before persistence.
- Commits Kafka consumer offsets **after** transactional PostgreSQL persistence.
- Tracks active supplier-delay alerts and resolves alerts when shipment-delivered events are processed.
- Includes reconciliation logic comparing Kafka offsets with stored records.
- Includes tests for ingestion and lifecycle behavior in `tests/`.

### Operational risk analytics

The dashboard reports total shipments, active and resolved alerts, supplier-level delay exposure, latest shipment state, historical supplier performance, and event/alert timelines.

**Delay-weighted units** multiply reported delay days by shipment quantity. They are intended for prioritization and **are not monetary loss estimates**.

### Databricks lakehouse

- **Bronze:** `workspace.default.shipments_databricks` — manually uploaded PostgreSQL status snapshot.
- **Silver:** `workspace.default.shipments_silver` — validated, typed shipment records.
- **Gold:** `workspace.default.supplier_risk_gold` — aggregated supplier risk metrics.

A Databricks serverless notebook job successfully refreshed Silver and Gold; a Bronze-table-update trigger was configured as active. A successful automated trigger firing after a fresh Bronze update has **not yet been verified**. SQL is recorded in `databricks/bronze_silver_gold.sql`.

### Airflow data-quality monitoring

The DAG `project04_supply_chain_quality` contains five sequential tasks:

1. `check_postgres_connection`
2. `validate_shipment_events`
3. `validate_supplier_metrics`
4. `validate_risk_alerts`
5. `monitor_data_freshness`

The five-task workflow succeeded in local testing, with retry handling and an enabled daily 9:00 AM **America/Chicago** schedule. Data older than 24 hours generates a **report-only freshness warning**, not a failed run. The scheduler requires the Mac, Airflow processes, and PostgreSQL to be operating.

### MLflow: shipment delay-risk prototype

The event history was not suitable for a meaningful binary on-time-versus-delayed classifier because it included almost no reliable on-time examples. Rather than misrepresent the outcomes, this project builds a **separate reproducible 1,200-row synthetic ML dataset**, with 508 delayed and 692 on-time labels.

Only features available at dispatch are used: supplier, quantity, planned lead time, and dispatch weekday. Recorded delay days, revised delivery date, and latest shipment status are excluded from prediction features to avoid target leakage.

Models were evaluated on a **chronological 80/20 split** (960 train, 240 test):

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC |
|---|---:|---:|---:|---:|---:|
| Majority-class baseline | 0.5792 | 0.0000 | 0.0000 | 0.0000 | 0.5000 |
| **Logistic Regression** | **0.6208** | **0.5694** | **0.4059** | **0.4740** | **0.6232** |
| Random Forest | 0.5500 | 0.4493 | 0.3069 | 0.3647 | 0.5518 |

Logistic Regression was the strongest candidate by F1 and ROC-AUC in this specific synthetic test. Its modest recall and synthetic training source mean the scores **must not be interpreted as real-world reliability**.

The saved model was loaded independently from MLflow and exercised through the Streamlit predictor. Illustrative examples: 19.12% estimated delay for `SUP-001`, 120 units, 10-day lead, Tuesday; 70.56% for `SUP-004`, 450 units, 3-day lead, Saturday. Risk bands displayed in the app are illustrative, not calibrated business thresholds.

## Repository layout

```text
project-04-real-time-logistics/
├── airflow/dags/supply_chain_quality_dag.py
├── dashboard/
│   ├── app.py
│   └── predictive_risk.py
├── databricks/bronze_silver_gold.sql
├── ml/
│   ├── generate_training_data.py
│   ├── train_delay_model.py
│   └── test_saved_model.py
├── spark/
├── sql/
├── src/
├── tests/
├── compose.yaml
└── README.md
```

## Running locally

**Prerequisites:** Python 3.12, PostgreSQL with the project schema and data, Docker for Kafka tests, and Java 17 for local Spark. Databricks requires a separate cloud workspace. The repo does not contain local databases, Docker volumes, training CSVs, or MLflow artifacts.

### Start the operational dashboard

Activate your project Python virtual environment and start PostgreSQL, then run:

```bash
python -m streamlit run dashboard/app.py
```

### Kafka (when needed)

```bash
docker compose up -d
```

Avoid `docker compose down -v` if you want to preserve the Kafka data volume.

### Run a reproducible synthetic ML experiment

```bash
python ml/generate_training_data.py
python ml/train_delay_model.py
```

Inspect MLflow locally:

```bash
mlflow ui --backend-store-uri "sqlite:///$(pwd)/mlflow.db" --host 127.0.0.1 --port 5000
```

**Model portability note:** The dashboard references an experiment-specific MLflow run ID in `dashboard/predictive_risk.py`. A fresh clone must train a model and update this reference (or implement dynamic model selection) before prediction works. Trained model artifacts and the local SQLite tracking store are intentionally not versioned.

### Start the Airflow development server

In the **separate Airflow environment**, configure paths and start:

```bash
export AIRFLOW_HOME="$PWD/.local_airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
airflow standalone
```

The DAG requires an available local `project04_logistics` PostgreSQL database. The code and source are provided, but setup is not yet one-command reproducible on a clean machine.

## Engineering trade-offs and next improvements

- Automate PostgreSQL-to-Databricks Bronze ingestion and verify an end-to-end table-update trigger.
- Integrate upstream workflow execution rather than only quality monitoring.
- Add deployable configuration, dependency lock files, sample data, and secret management.
- Add CI, end-to-end integration tests, failure notifications, and recovery drills.
- Replace synthetic ML outcomes with sufficiently varied real labeled data, calibrate risk scores, and add drift monitoring.
- Remove the fixed MLflow run ID from dashboard configuration in favor of a model alias or configurable model URI.
- Deploy stateful services on persistent infrastructure rather than relying on a local laptop.

---

**Project:** Personal data engineering and supply chain analytics portfolio prototype  
**Data:** Synthetic/simulated  
**Status:** Functional local system with selected Databricks cloud components; not a production deployment
