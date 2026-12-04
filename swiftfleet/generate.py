import argparse
import json
import math
from datetime import datetime, timedelta, timezone
import numpy as np
import pandas as pd
from . import catalog, settings as S
from .util import atomic_json


def black_friday(day):
    first = day.replace(month=11, day=1)
    first_thursday = first + timedelta(days=(3-first.weekday()) % 7)
    return day.month == 11 and day.date() == (first_thursday+timedelta(days=22)).date()


def generate(days=98, seed=42, end="2026-11-27"):
    S.directories()
    rng = np.random.default_rng(seed)
    end_dt = datetime.fromisoformat(end).replace(tzinfo=timezone.utc) + timedelta(days=1)
    start = end_dt - timedelta(days=days)
    merchants, menus = catalog.merchants(), catalog.menus()
    pd.DataFrame(merchants).to_csv(S.DATA / "merchants.csv", index=False)
    pd.DataFrame(menus).to_csv(S.DATA / "menus.csv", index=False)
    pd.DataFrame([{"customer_id": f"C{i:04d}", "home_zone": list(S.ZONES)[i % 4]} for i in range(2000)]).to_csv(S.DATA / "customers.csv", index=False)
    pd.DataFrame([{"courier_id": f"D{i:03d}", "zone": list(S.ZONES)[(i // 4) % 4],
                   "vehicle": ["bike", "scooter", "car", "walk"][i % 4]} for i in range(120)]).to_csv(S.DATA / "couriers.csv", index=False)
    hourly, orders = [], []
    for offset in range(days * 24):
        hour = start + timedelta(hours=offset)
        bf = black_friday(hour)
        rain = round(float(rng.uniform(0, 1)), 3)
        ordinary_promo = hour.timetuple().tm_yday % 9 == 0
        for z, zone in enumerate(S.ZONES):
            for service in ("food", "ride"):
                discount = (25 if service == "food" else 15) if bf else (10 if ordinary_promo else 0)
                peak = (hour.hour in (11, 12, 13, 18, 19, 20)) if service == "food" else (hour.hour in (7, 8, 9, 17, 18, 19, 22))
                mu = (.3 + 1.6*peak + .5*(8 <= hour.hour <= 22)) * (1+.15*z)
                mu *= (1+discount/15) * (1.2 if hour.weekday() >= 5 else 1) * (1+.25*rain)
                count = int(rng.poisson(mu))
                hourly.append({"timestamp": hour.isoformat(), "zone": zone, "service": service,
                               "discount_pct": discount, "rain_index": rain, "orders": count})
                for _ in range(count):
                    merchant = merchants[z*3 + int(rng.integers(0, 3))] if service == "food" else None
                    vehicle = str(rng.choice(["bike", "scooter", "car", "walk"], p=[.5, .25, .2, .05])) if service == "food" else "car"
                    distance = round(float(np.clip(rng.gamma(2, 1.7 if service == "food" else 3), .2, 30)), 2)
                    traffic = round(float(np.clip(rng.normal(.35 + .25*peak + .2*bf, .12), 0, 1)), 3)
                    request = {"service": service, "zone": zone, "customer_id": f"C{int(rng.integers(2000)):04d}",
                               "vehicle": vehicle, "distance_km": distance, "traffic_index": traffic,
                               "merchant_id": merchant["merchant_id"] if merchant else None,
                               "menu_id": f"{merchant['merchant_id']}-{int(rng.integers(1,4))}" if merchant else None,
                               "quantity": int(rng.integers(1, 3)) if merchant else 1}
                    price = catalog.quote(request, sale=bf)
                    if ordinary_promo and not bf:
                        price["discount_pct"] = 10
                        price["discount_cents"] = (price["list_price_cents"]*10+50)//100
                        price["payable_cents"] = price["list_price_cents"]-price["discount_cents"]
                    speed = {"car": 26, "scooter": 20, "bike": 15, "walk": 5}[vehicle]
                    travel = distance / speed * 60 * (1 + traffic * (1.1 if vehicle == "car" else .35))
                    actual = max(2, travel + (14 if service == "food" else 4) + 3*rain + rng.normal(0, 2.5))
                    eligible = [i for i in range(120) if ["bike", "scooter", "car", "walk"][i % 4] == vehicle and (i // 4) % 4 == z]
                    orders.append({"order_id": f"H{len(orders)+1:07d}",
                                   "created_at": (hour+timedelta(seconds=int(rng.integers(3600)))).isoformat(),
                                   **request, **price, "courier_id": f"D{int(rng.choice(eligible)):03d}",
                                   "actual_minutes": round(float(actual), 2), "late": int(actual > 45),
                                   "is_black_friday": int(bf)})
    pd.DataFrame(orders).sort_values("created_at").to_csv(S.DATA / "historical_orders.csv", index=False)
    pd.DataFrame(hourly).to_csv(S.DATA / "hourly_demand.csv", index=False)
    # A separate, explicitly synthetic normal telemetry reference for the AIOps model.
    telemetry = pd.DataFrame({"cpu_percent": np.clip(rng.normal(15, 5, 1500), 0, 100),
                              "api_p95_seconds": np.clip(rng.normal(.03, .01, 1500), .001, 1),
                              "pending": rng.poisson(4, 1500),
                              "oldest_pending_seconds": rng.uniform(0, 2, 1500)})
    telemetry.to_csv(S.DATA / "normal_telemetry.csv", index=False)
    manifest = {"seed": seed, "days": days, "orders": len(orders), "hourly_rows": len(hourly),
                "start": start.isoformat(), "end_exclusive": end_dt.isoformat(),
                "all_data_is_synthetic": True, "scenario_black_friday": "2026-11-27"}
    atomic_json(S.DATA / "dataset.json", manifest)
    print(json.dumps(manifest, indent=2))


def main(args=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=98)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--end", default="2026-11-27")
    ns = parser.parse_args(args)
    if not 2 <= ns.days <= 365:
        parser.error("Use 2..365 days; training needs at least 35")
    generate(ns.days, ns.seed, ns.end)
