import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.getenv("SWIFTFLEET_DATA", ROOT / "data")).resolve()
DB = DATA / "operations.sqlite"
MODELS = DATA / "models"
REPORTS = DATA / "reports"
TRANSPORT = os.getenv("TRANSPORT", "sqlite")
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "swiftfleet.orders.v1"
GROUP = "swiftfleet-dispatch-v1"
API = os.getenv("API_URL", "http://127.0.0.1:8000")
ZONES = {"Mitte": (52.520, 13.405), "Kreuzberg": (52.498, 13.403),
         "Neukolln": (52.481, 13.435), "Charlottenburg": (52.516, 13.305)}


def directories():
    for path in (DATA, MODELS, REPORTS):
        path.mkdir(parents=True, exist_ok=True)


def tracking_uri():
    # A local database URI lets training work even when the MLflow UI is stopped.
    return "sqlite:///" + str(DATA / "mlflow.sqlite")
