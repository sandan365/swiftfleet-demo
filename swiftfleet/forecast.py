import argparse
import math
import joblib
import pandas as pd
from . import settings as S
from .features import FORECAST_FEATURES
from .generate import black_friday
from .util import read_json


def forecast(date="2026-11-27", hours=24, service_minutes=30, utilization=.8):
    origin = pd.Timestamp(date, tz="UTC")
    raw = pd.read_csv(S.DATA / "hourly_demand.csv")
    raw["timestamp"] = pd.to_datetime(raw.timestamp, utc=True)
    # Never use observed target-date demand in an advance capacity plan.
    history = raw[raw.timestamp < origin]
    manifest = read_json(S.MODELS / "forecast_champion.json", {})
    if manifest and pd.Timestamp(manifest["training_end"]) >= origin:
        raise ValueError("Model training overlaps this forecast origin; choose a later origin")
    model = joblib.load(S.MODELS / manifest["artifact"]) if manifest else None
    lookup = {(r.timestamp, r.zone, r.service): float(r.orders) for r in history.itertuples()}
    result = []
    for step in range(hours):
        at = origin + pd.Timedelta(hours=step)
        for zone in S.ZONES:
            for service in ("food", "ride"):
                row = {"zone": zone, "service": service, "hour": at.hour, "weekday": at.dayofweek,
                       "rain_index": .5, "discount_pct": (25 if service == "food" else 15) if black_friday(at.to_pydatetime()) else 0}
                for lag in (1, 24, 168):
                    key = (at-pd.Timedelta(hours=lag), zone, service)
                    if key not in lookup:
                        raise ValueError("Need 7 continuous historical days immediately before the forecast date")
                    row[f"lag_{lag}"] = lookup[key]
                predicted = max(0, float(model.predict(pd.DataFrame([row])[FORECAST_FEATURES])[0])) if model else row["lag_168"]
                lookup[(at, zone, service)] = predicted
                result.append({"timestamp": at.isoformat(), "zone": zone, "service": service,
                               "forecast_orders": round(predicted, 3),
                               "couriers_needed": math.ceil(predicted*service_minutes/60/utilization),
                               "source": "recursive_model" if model else "seasonal_baseline"})
    output = pd.DataFrame(result)
    output.to_csv(S.REPORTS / "capacity_plan.csv", index=False)
    print(output.groupby("service")[["forecast_orders", "couriers_needed"]].sum().round(1))
    print("couriers_needed is summed courier-hours; inspect per-hour rows, not this sum, for concurrent headcount.")


def main(args=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default="2026-11-27")
    parser.add_argument("--hours", type=int, choices=range(1, 49), default=24)
    parser.add_argument("--service-minutes", type=float, default=30)
    parser.add_argument("--utilization", type=float, default=.8)
    ns = parser.parse_args(args)
    if ns.service_minutes <= 0 or not 0 < ns.utilization < 1:
        parser.error("service minutes must be positive; utilization must be between zero and one")
    forecast(ns.date, ns.hours, ns.service_minutes, ns.utilization)
