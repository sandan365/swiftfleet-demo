import pandas as pd

FORECAST_FEATURES = ["zone", "service", "hour", "weekday", "discount_pct", "rain_index", "lag_1", "lag_24", "lag_168"]
ETA_FEATURES = ["zone", "service", "vehicle", "distance_km", "traffic_index"]
TELEMETRY_FEATURES = ["cpu_percent", "api_p95_seconds", "pending", "oldest_pending_seconds"]


def forecast_features(frame):
    frame = frame.copy()
    frame["timestamp"] = pd.to_datetime(frame.timestamp, utc=True)
    frame = frame.sort_values(["zone", "service", "timestamp"])
    group = frame.groupby(["zone", "service"]).orders
    for lag in (1, 24, 168):
        frame[f"lag_{lag}"] = group.shift(lag)
    frame["hour"] = frame.timestamp.dt.hour
    frame["weekday"] = frame.timestamp.dt.weekday
    return frame.dropna().sort_values("timestamp").reset_index(drop=True)


def temporal_split(frame, column):
    times = sorted(pd.to_datetime(frame[column], utc=True).unique())
    if len(times) < 100:
        raise ValueError("Not enough observations for chronological train/validation/test split")
    a, b = times[int(len(times)*.70)], times[int(len(times)*.85)]
    ts = pd.to_datetime(frame[column], utc=True)
    return frame[ts < a].copy(), frame[(ts >= a) & (ts < b)].copy(), frame[ts >= b].copy()
