import hashlib
import json
import time
import uuid
from contextlib import contextmanager
import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.decomposition import PCA
from sklearn.ensemble import HistGradientBoostingRegressor, IsolationForest
from sklearn.inspection import permutation_importance
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from . import settings as S
from .features import ETA_FEATURES, FORECAST_FEATURES, TELEMETRY_FEATURES, forecast_features, temporal_split
from .util import atomic_json, read_json
from .validate import validate


@contextmanager
def training_lock():
    # Linux/macOS/WSL flock is released automatically after a crash.
    import fcntl
    S.directories()
    with (S.DATA / "training.lock").open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("A training job is already running") from exc
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def scores(y, prediction):
    y, prediction = np.asarray(y), np.asarray(prediction)
    return {"mae": float(mean_absolute_error(y, prediction)),
            "rmse": float(np.sqrt(mean_squared_error(y, prediction))),
            "wape": float(np.abs(y-prediction).sum() / max(1e-9, np.abs(y).sum()))}


def pipeline(features):
    categorical = [x for x in features if x in ("zone", "service", "vehicle")]
    numeric = [x for x in features if x not in categorical]
    transform = ColumnTransformer([("category", OneHotEncoder(handle_unknown="ignore", sparse_output=False), categorical),
                                   ("number", "passthrough", numeric)])
    return make_pipeline(transform, HistGradientBoostingRegressor(max_iter=80, max_leaf_nodes=15,
                         learning_rate=.08, l2_regularization=1, random_state=42))


def train_one(name, frame, features, target, time_column, mlflow):
    train, val, test = temporal_split(frame, time_column)
    model = pipeline(features)
    model.fit(train[features], train[target])
    pv, pt = np.maximum(0, model.predict(val[features])), np.maximum(0, model.predict(test[features]))
    if name == "forecast":
        bv, bt = val.lag_168, test.lag_168
    else:
        bv, bt = np.full(len(val), train[target].median()), np.full(len(test), train[target].median())
    validation, holdout = scores(val[target], pv), scores(test[target], pt)
    baseline_val, baseline_test = scores(val[target], bv), scores(test[target], bt)
    incumbent_mae = None
    incumbent = read_json(S.MODELS / f"{name}_champion.json", {})
    if incumbent:
        old_model = joblib.load(S.MODELS / incumbent["artifact"])
        incumbent_mae = float(mean_absolute_error(val[target], old_model.predict(val[features])))
    threshold = min(baseline_val["mae"], incumbent_mae*1.02 if incumbent_mae is not None else float("inf"))
    promote = validation["mae"] <= threshold
    with mlflow.start_run(run_name=name) as run:
        run_id = run.info.run_id
        mlflow.log_params({"model": "HistGradientBoostingRegressor", "max_iter": 80, "seed": 42,
                           "split": "chronological_70_15_15", "features": ",".join(features),
                           "train_rows": len(train), "validation_rows": len(val), "test_rows": len(test)})
        for prefix, values in [("validation", validation), ("test", holdout),
                               ("baseline_validation", baseline_val), ("baseline_test", baseline_test)]:
            mlflow.log_metrics({f"{prefix}_{k}": v for k, v in values.items()})
        sample = val.sample(min(400, len(val)), random_state=42)
        importance = permutation_importance(model, sample[features], sample[target],
                                            scoring="neg_mean_absolute_error", n_repeats=2, n_jobs=1, random_state=42)
        pd.DataFrame({"feature": features, "mae_increase": importance.importances_mean,
                      "std": importance.importances_std}).sort_values("mae_increase", ascending=False).to_csv(S.REPORTS / f"{name}_importance.csv", index=False)
        evaluation = test[[time_column, "zone", "service"]].copy()
        evaluation["actual"], evaluation["prediction"], evaluation["baseline"] = test[target], pt, np.asarray(bt)
        evaluation.to_csv(S.REPORTS / f"{name}_holdout.csv", index=False)
        from mlflow.models import infer_signature
        mlflow.sklearn.log_model(model, artifact_path="model", input_example=train[features].head(3),
                                signature=infer_signature(train[features].head(10), model.predict(train[features].head(10))))
        registered = mlflow.register_model(f"runs:/{run_id}/model", f"swiftfleet_{name}")
        client = mlflow.tracking.MlflowClient()
        client.set_registered_model_alias(f"swiftfleet_{name}", "candidate", registered.version)
        artifact = f"{name}_{run_id}.joblib"
        joblib.dump(model, S.MODELS / artifact)
        report = {"name": name, "run_id": run_id, "version": str(registered.version), "artifact": artifact,
                  "trained_at": time.time(), "training_end": str(train[time_column].max()),
                  "validation": validation, "test": holdout, "baseline_validation": baseline_val,
                  "baseline_test": baseline_test, "incumbent_validation_mae": incumbent_mae,
                  "promoted": bool(promote), "gate": "validation MAE <= baseline and <= 1.02 * incumbent MAE"}
        atomic_json(S.REPORTS / f"{name}.json", report)
        mlflow.log_artifact(str(S.REPORTS / f"{name}.json"))
        mlflow.log_artifact(str(S.REPORTS / f"{name}_importance.csv"))
        mlflow.log_artifact(str(S.REPORTS / f"{name}_holdout.csv"))
        mlflow.set_tag("promotion", "passed" if promote else "rejected")
        if promote:
            client.set_registered_model_alias(f"swiftfleet_{name}", "champion", registered.version)
            # The API reads this atomic local pointer; MLflow availability is not in the request path.
            if incumbent:
                atomic_json(S.MODELS / f"{name}_previous.json", incumbent)
            atomic_json(S.MODELS / f"{name}_champion.json", report)
    return report


def train():
    import mlflow
    import mlflow.sklearn
    with training_lock():
        started = time.time()
        atomic_json(S.REPORTS / "pipeline.json", {"state": "running", "started": started})
        try:
            validate()
            mlflow.set_tracking_uri(S.tracking_uri())
            client = mlflow.tracking.MlflowClient()
            name = "swiftfleet-local"
            if client.get_experiment_by_name(name) is None:
                client.create_experiment(name, artifact_location=(S.DATA / "mlartifacts").as_uri())
            mlflow.set_experiment(name)
            demand = forecast_features(pd.read_csv(S.DATA / "hourly_demand.csv"))
            orders = pd.read_csv(S.DATA / "historical_orders.csv")
            if pd.to_datetime(orders.created_at).max()-pd.to_datetime(orders.created_at).min() < pd.Timedelta(days=34):
                raise ValueError("Training requires at least 35 generated days")
            forecast_report = train_one("forecast", demand, FORECAST_FEATURES, "orders", "timestamp", mlflow)
            eta_report = train_one("eta", orders, ETA_FEATURES, "actual_minutes", "created_at", mlflow)
            train_orders, _, test_orders = temporal_split(orders, "created_at")
            numeric = ["distance_km", "traffic_index", "list_price_cents", "quantity"]
            # PCA has no target: preprocessing is fitted only on the training partition.
            pca = make_pipeline(StandardScaler(), PCA(n_components=2, random_state=42))
            pca.fit(train_orders[numeric])
            embedding = pca.transform(test_orders[numeric].head(500))
            pd.DataFrame({"pc1": embedding[:, 0], "pc2": embedding[:, 1],
                          "service": test_orders.service.head(500).values}).to_csv(S.REPORTS / "pca.csv", index=False)
            variance = pca[-1].explained_variance_ratio_.tolist()
            atomic_json(S.REPORTS / "pca.json", {"explained_variance_ratio": variance, "features": numeric})
            normal = pd.read_csv(S.DATA / "normal_telemetry.csv")
            detector = IsolationForest(n_estimators=60, max_samples=256, contamination=.02, random_state=42, n_jobs=1)
            detector.fit(normal[TELEMETRY_FEATURES])
            joblib.dump(detector, S.MODELS / "anomaly.joblib")
            reference = {}
            for col in ("distance_km", "traffic_index"):
                edges = np.unique(np.quantile(train_orders[col], np.linspace(0, 1, 11)))
                edges[0], edges[-1] = -1e12, 1e12
                counts, _ = np.histogram(train_orders[col], bins=edges)
                reference[col] = {"edges": edges.tolist(), "proportions": (counts/counts.sum()).tolist()}
            atomic_json(S.MODELS / "drift_reference.json", reference)
            dataset_hash = hashlib.sha256((S.DATA / "dataset.json").read_bytes()).hexdigest()
            with mlflow.start_run(run_name="pca-anomaly-drift"):
                mlflow.log_param("dataset_manifest_sha256", dataset_hash)
                mlflow.log_metric("pca_retained_variance", sum(variance))
                for path in (S.REPORTS / "pca.csv", S.REPORTS / "pca.json", S.MODELS / "anomaly.joblib",
                             S.MODELS / "drift_reference.json", S.REPORTS / "quality.json", S.DATA / "dataset.json"):
                    mlflow.log_artifact(str(path))
            report = {"state": "succeeded", "started": started, "finished": time.time(),
                      "forecast_promoted": forecast_report["promoted"], "eta_promoted": eta_report["promoted"],
                      "dataset_manifest_sha256": dataset_hash}
            atomic_json(S.REPORTS / "pipeline.json", report)
            print(json.dumps(report, indent=2))
        except Exception as exc:
            atomic_json(S.REPORTS / "pipeline.json", {"state": "failed", "started": started,
                                                     "finished": time.time(), "error": str(exc)[:500]})
            raise


def rollback(name):
    import mlflow
    previous = read_json(S.MODELS / f"{name}_previous.json")
    if not previous:
        raise ValueError("No previous promoted model exists")
    mlflow.set_tracking_uri(S.tracking_uri())
    mlflow.tracking.MlflowClient().set_registered_model_alias(f"swiftfleet_{name}", "champion", previous["version"])
    current = read_json(S.MODELS / f"{name}_champion.json")
    atomic_json(S.MODELS / f"{name}_champion.json", previous)
    atomic_json(S.MODELS / f"{name}_previous.json", current)
    print(f"Rolled {name} back to version {previous['version']}")
