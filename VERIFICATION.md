# Verification record

Prepared on 23 November 2026. This archive contains source scripts and
configuration; it does not contain an already-running infrastructure stack.

## Checks performed

- Parsed all 21 Python sources, including the Airflow DAG and tests.
- Parsed the six YAML configuration/workflow files and the Grafana JSON.
- Checked Bash syntax for all five shell scripts.
- Checked that Compose bind-mount source paths exist.
- Checked that the provisioned Grafana dashboard has 12 panels.
- Ran the final 12-test suite successfully (about 1.8 seconds in the preparation
  environment). Tests cover API intake/control behavior, idempotency conflicts,
  concurrent queue admission, durable Kafka-event dispatch effects, lease recovery,
  dead letters, pricing, synthetic data reconciliation, time-series lags, PSI,
  and the incident assistant's action threshold, cooldown and pause handling.
- Generated a separate temporary 35-day dataset: 11,279 orders and 6,720 hourly
  rows. Quality checks passed.
- Fitted the forecast and ETA preprocessing/model pipelines on chronological
  partitions of that temporary dataset using the available CPU libraries.
- Ran the seasonal-baseline capacity planner and confirmed 192 rows for
  24 hours × four zones × two services.
- Removed the temporary data/models after those checks. The archive includes
  the generator, not precomputed data or model weights.

The small untracked model smoke check produced validation MAE of about 1.11
orders per zone/service/hour and 2.24 minutes for ETA. These are only evidence
that the code path fitted and predicted on that temporary synthetic dataset.
They are not the default 98-day experiment, an MLflow run, a production accuracy
claim or a performance guarantee for your PC.

## Environment difference

Checks used Python 3.12.14 with the available runtime libraries: NumPy 2.3.5,
pandas 2.2.3, scikit-learn 1.8.0, FastAPI 0.141.1, Pydantic 2.13.4,
HTTPX 0.28.1, joblib 1.5.3 and psutil 7.2.2. Some are newer than the project's
direct pins. The pinned environment was not installed end to end here.

The available FastAPI/Starlette test client emitted an HTTPX deprecation warning;
the request/response tests passed. The project uses its own specified versions
when you install it.

## Not executed here

- Docker image builds or Compose service startup; Docker was unavailable.
- Kafka network connectivity, producer callbacks, consumer offset behavior,
  broker restart or persistence across a real container recreation.
- Prometheus `promtool`, scrape connectivity, alert evaluation or a rendered
  Grafana/Streamlit UI.
- The MLflow tracking/registry/alias/artifact flow; MLflow was unavailable.
- Airflow installation, DAG import in the actual Airflow environment or DAG execution.
- Ollama download, CPU generation, or model memory measurements.
- Sustained end-to-end load tests or measurement on an 8 GB i7 PC.

The README supplies staged commands for those checks. Treat its RAM figures
as planning estimates. Its reliability claims describe the implemented local
contracts and stated limits, not production certification.
