import argparse
import json
import time
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
from . import db, settings as S
from .features import TELEMETRY_FEATURES
from .util import admin_headers, atomic_json, http, read_json


def retrieve(query):
    paths = sorted((S.ROOT / "runbooks").glob("*.md"))
    docs = [p.read_text() for p in paths]
    matrix = TfidfVectorizer(stop_words="english").fit_transform(docs + [query])
    scores = cosine_similarity(matrix[-1], matrix[:-1]).ravel()
    idx = int(scores.argmax())
    return {"file": paths[idx].name, "score": float(scores[idx]), "text": docs[idx][:2500]}


def psi(reference, values):
    if len(values) < 50:
        return None
    counts, _ = np.histogram(values, bins=reference["edges"])
    actual = np.maximum(counts / max(1, counts.sum()), .0001)
    expected = np.maximum(np.asarray(reference["proportions"]), .0001)
    return float(((actual-expected)*np.log(actual/expected)).sum())


def drift():
    reference = read_json(S.MODELS / "drift_reference.json", {})
    with db.connect() as conn:
        rows = conn.execute("SELECT payload FROM orders WHERE created>? ORDER BY created DESC LIMIT 300", (time.time()-900,)).fetchall()
    payloads = [json.loads(r[0]) for r in rows]
    return {col: psi(ref, [r[col] for r in payloads]) for col, ref in reference.items()}


def summarize_with_llm(evidence, runbook):
    # Read-only explanation. Model output is never parsed into commands or controls.
    try:
        code, result = http("http://127.0.0.1:11434/api/generate", {
            "model": "qwen2.5:0.5b", "stream": False, "keep_alive": 0,
            "system": "Explain a local simulation incident in at most five sentences. Use only the given facts. Do not claim an action was executed. Do not output shell commands.",
            "prompt": json.dumps({"observations": evidence, "trusted_runbook": runbook}),
            "options": {"num_ctx": 1024, "num_predict": 160, "num_thread": 2, "num_gpu": 0, "temperature": 0}}, timeout=90)
        return result.get("response", "No explanation available") if code == 200 else "Local LLM unavailable"
    except Exception:
        return "Local LLM unavailable; use the deterministic evidence and runbook."


def conditions(status, options, detector):
    issues = {}
    if status["pending"] > 50 or status["oldest_pending_seconds"] > 10:
        issues["backlog"] = {"pending": status["pending"], "oldest_seconds": status["oldest_pending_seconds"],
                             "workers": status["controls"]["workers"], "paused": status["controls"]["paused"]}
    if not status["kafka_healthy"] or status["unpublished"] > 30:
        issues["broker"] = {"healthy": status["kafka_healthy"], "outbox": status["unpublished"], "lag": status["kafka_lag"]}
    pipeline = read_json(S.REPORTS / "pipeline.json", {})
    if pipeline.get("state") == "failed":
        issues["training"] = pipeline
    if not pipeline or time.time()-pipeline.get("finished", pipeline.get("started", 0)) > 72*3600:
        issues["model_freshness"] = {"last_pipeline": pipeline, "threshold_hours": 72}
    if not (S.MODELS / "eta_champion.json").exists():
        issues["model_missing"] = {"effect": "API is using its baseline ETA"}
    for name in ("eta", "forecast"):
        evaluation = read_json(S.REPORTS / f"{name}.json", {})
        if evaluation and not evaluation.get("promoted", False):
            issues[f"model_validation_{name}"] = {"validation": evaluation["validation"],
                "baseline": evaluation["baseline_validation"], "gate": evaluation["gate"],
                "effect": "Candidate rejected; existing champion or baseline retained"}
    if status["dead_letters"]:
        issues["dead_letters"] = {"count": status["dead_letters"], "note": "Cumulative; review local quarantine rows"}
    if options.check_mlflow:
        try:
            code, _ = http("http://127.0.0.1:5000/health")
            if code != 200:
                issues["mlflow"] = {"health_http": code}
        except Exception:
            issues["mlflow"] = {"health": "unreachable"}
    if options.check_airflow:
        try:
            code, health = http("http://127.0.0.1:8080/health")
            if code != 200 or health.get("scheduler", {}).get("status") != "healthy":
                issues["airflow"] = {"health_http": code, "health": health}
        except Exception:
            issues["airflow"] = {"health": "unreachable"}
    airflow_report = read_json(S.REPORTS / "airflow.json", {})
    if airflow_report.get("state") == "failed":
        issues["airflow_task"] = airflow_report
    drift_scores = drift()
    if any(value is not None and value > .25 for value in drift_scores.values()):
        issues["data_drift"] = {"psi": drift_scores, "threshold": .25, "note": "Heuristic; not proof of accuracy loss"}
    anomaly_score = None
    if detector is not None:
        sample = pd.DataFrame([{key: status[key] for key in TELEMETRY_FEATURES}])
        anomaly_score = float(detector.decision_function(sample)[0])
        if anomaly_score < 0:
            issues["telemetry_anomaly"] = {"decision_score": anomaly_score, "reference": "synthetic normal telemetry"}
    return issues, drift_scores, anomaly_score


def main(args=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--auto", action="store_true", help="Enable bounded controls after 3 consecutive samples")
    parser.add_argument("--llm", action="store_true", help="Optional local Ollama explanation on new incidents")
    parser.add_argument("--check-mlflow", action="store_true")
    parser.add_argument("--check-airflow", action="store_true")
    ns = parser.parse_args(args)
    db.init()
    detector_path = S.MODELS / "anomaly.joblib"
    detector = joblib.load(detector_path) if detector_path.exists() else None
    streak, healthy = {}, {}
    last_action = read_json(S.REPORTS / "assistant.json", {}).get("last_action_at", 0)
    while True:
        status = None
        try:
            code, status = http(S.API + "/status")
            if code != 200:
                raise RuntimeError(f"API status {code}")
            issues, drift_scores, anomaly_score = conditions(status, ns, detector)
        except Exception as exc:
            status = None
            issues, drift_scores, anomaly_score = {"api_unavailable": {"error": str(exc)[:200]}}, {}, None
        for category, evidence in issues.items():
            streak[category] = streak.get(category, 0)+1
            healthy[category] = 0
            book = retrieve(category.replace("_", " ") + " " + json.dumps(evidence))
            # Preserve explanations across updates; only invoke the small LLM for a new ticket.
            with db.connect() as conn:
                old = conn.execute("SELECT body FROM tickets WHERE category=? AND state='open'", (category,)).fetchone()
            explanation = json.loads(old[0]).get("llm_explanation") if old else None
            if ns.llm and not old:
                explanation = summarize_with_llm(evidence, book["text"])
            body = {"summary": category.replace("_", " "), "evidence": evidence, "runbook": book,
                    "llm_explanation": explanation, "detector": "rule" if category != "telemetry_anomaly" else "IsolationForest"}
            ticket, created = db.upsert_ticket(category, body)
            if created:
                print(json.dumps({"ticket_created": ticket, "category": category}), flush=True)
        with db.connect() as conn:
            open_categories = [r[0] for r in conn.execute("SELECT category FROM tickets WHERE state='open'")]
        for category in open_categories:
            if category in issues or (status is None and category != "api_unavailable"):
                continue
            streak[category] = 0
            healthy[category] = healthy.get(category, 0)+1
            if healthy[category] >= 3:
                db.resolve_ticket(category)
        action = None
        if (ns.auto and status is not None and streak.get("backlog", 0) >= 3 and "backlog" in issues
                and time.time()-last_action >= 60 and status["kafka_healthy"] and not status["controls"]["paused"]):
            cfg = status["controls"]
            patch = {"workers": cfg["workers"]+1} if cfg["workers"] < 4 else (
                {"rate_limit_rps": max(5, cfg["rate_limit_rps"]-5)} if cfg["rate_limit_rps"] > 5 else {})
            if patch:
                try:
                    code, result = http(S.API + "/control", patch, {**admin_headers(), "X-Actor": "incident-assistant"})
                    action = {"patch": patch, "http_status": code, "result": result}
                    if code == 200:
                        last_action = time.time()
                except Exception as exc:
                    action = {"error": str(exc)[:200]}
                print(json.dumps({"action": action}), flush=True)
        atomic_json(S.REPORTS / "assistant.json", {"checked_at": time.time(), "open_conditions": list(issues),
                    "mode": "bounded_auto" if ns.auto else "observe", "last_action_at": last_action,
                    "last_action": action, "drift_psi": drift_scores, "anomaly_score": anomaly_score})
        if ns.once:
            break
        time.sleep(10)
