import threading
from . import settings as S
from .util import read_json

LOCK = threading.Lock()
CACHE = {}


def predict_eta(payload):
    manifest = read_json(S.MODELS / "eta_champion.json", {})
    key = manifest.get("artifact")
    if key:
        try:
            import joblib
            import pandas as pd
            with LOCK:
                if CACHE.get("key") != key:
                    CACHE.clear()
                    CACHE.update(key=key, model=joblib.load(S.MODELS / key))
                value = float(CACHE["model"].predict(pd.DataFrame([payload]))[0])
            return {"minutes": round(max(1, value), 1), "source": "model", "version": manifest["version"]}
        except Exception:
            # Intake continues if a model artifact is unavailable. This is visible in each response.
            pass
    speed = {"car": 25, "scooter": 20, "bike": 15, "walk": 5}[payload["vehicle"]]
    value = payload["distance_km"] / speed * 60 * (1 + payload["traffic_index"]) + (12 if payload["service"] == "food" else 3)
    return {"minutes": round(value, 1), "source": "baseline", "version": None}
