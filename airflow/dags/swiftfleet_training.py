"""Lightweight parse; execute ML in the project's venv, 
never Airflow's environment."""
import json
import os
from pathlib import Path
import shlex
import tempfile
import time
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT = Path(os.environ["SWIFTFLEET_ROOT"])


def outcome(context, state):
    folder = ROOT / "data" / "reports"
    folder.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=folder, delete=False) as out:
        json.dump({"state": state, "time": time.time(), "dag_id": context["dag"].dag_id,
                   "task_id": context.get("task_instance").task_id if context.get("task_instance") else None}, out)
        path = out.name
    os.replace(path, folder / "airflow.json")


def failed(context):
    outcome(context, "failed")


def succeeded(context):
    outcome(context, "succeeded")


def command(*args):
    return shlex.join([str(ROOT / ".venv/bin/python"), str(ROOT / "run.py"), *args])


with DAG("swiftfleet_daily_ml", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
         schedule="@daily", catchup=False, max_active_runs=1, on_failure_callback=failed,
         on_success_callback=succeeded,
         default_args={"owner": "local-demo", "retries": 1, "retry_delay": timedelta(seconds=30),
                       "execution_timeout": timedelta(minutes=20)}, tags=["swiftfleet", "cpu"]) as dag:
    quality = BashOperator(task_id="data_quality", bash_command=command("validate"), cwd=str(ROOT))
    training = BashOperator(task_id="train_evaluate_promote", bash_command=command("train"), cwd=str(ROOT))
    plan = BashOperator(task_id="capacity_plan", bash_command=command("forecast", "--date", "2026-11-27"), cwd=str(ROOT))
    quality >> training >> plan
