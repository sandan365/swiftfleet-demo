import json
import time
import numpy as np
import pandas as pd
from . import settings as S
from .util import atomic_json


def validate():
    orders = pd.read_csv(S.DATA / "historical_orders.csv")
    hourly = pd.read_csv(S.DATA / "hourly_demand.csv")
    menus = pd.read_csv(S.DATA / "menus.csv")
    merchants = pd.read_csv(S.DATA / "merchants.csv")
    checks = {
        "unique_order_ids": orders.order_id.is_unique,
        "nonnegative_prices": bool((orders.payable_cents >= 0).all()),
        "price_arithmetic": bool((orders.list_price_cents-orders.discount_cents == orders.payable_cents).all()),
        "finite_targets": bool(np.isfinite(orders.actual_minutes).all() and (orders.actual_minutes > 0).all()),
        "valid_zones": set(orders.zone) <= set(S.ZONES),
        "valid_customers": set(orders.customer_id) <= set(pd.read_csv(S.DATA / "customers.csv").customer_id),
        "valid_couriers": set(orders.courier_id) <= set(pd.read_csv(S.DATA / "couriers.csv").courier_id),
        "food_merchant_fk": set(orders.loc[orders.service == "food", "merchant_id"]) <= set(merchants.merchant_id),
        "food_menu_fk": set(orders.loc[orders.service == "food", "menu_id"]) <= set(menus.menu_id),
        "ride_discount_15": bool((orders.loc[(orders.service == "ride") & (orders.is_black_friday == 1), "discount_pct"] == 15).all()),
        "unique_hourly_keys": not hourly.duplicated(["timestamp", "zone", "service"]).any(),
        "hourly_sum_equals_orders": int(hourly.orders.sum()) == len(orders),
    }
    food = orders[orders.service == "food"]
    menu_owner = dict(zip(menus.menu_id, menus.merchant_id))
    checks["menu_belongs_to_merchant"] = bool((food.menu_id.map(menu_owner) == food.merchant_id).all())
    hours = pd.to_datetime(hourly.timestamp, utc=True)
    expected = len(pd.date_range(hours.min(), hours.max(), freq="h")) * len(S.ZONES) * 2
    checks["complete_hourly_grid"] = len(hourly) == expected
    orders["timestamp"] = pd.to_datetime(orders.created_at, utc=True).dt.floor("h")
    actual = orders.groupby(["timestamp", "zone", "service"]).size().rename("actual")
    joined = hourly.assign(timestamp=hours).set_index(["timestamp", "zone", "service"]).join(actual)
    checks["hourly_counts_match_events"] = bool((joined.orders == joined.actual.fillna(0)).all())
    report = {"time": time.time(), "passed": all(checks.values()), "checks": {k: bool(v) for k,v in checks.items()}}
    atomic_json(S.REPORTS / "quality.json", report)
    print(json.dumps(report, indent=2))
    if not report["passed"]:
        raise ValueError("Data quality gate failed; see data/reports/quality.json")
    return report
