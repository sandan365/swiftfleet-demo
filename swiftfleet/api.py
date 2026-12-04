import hmac
import json
import os
import threading
import time
from contextlib import asynccontextmanager
from typing import Annotated
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from . import catalog, db, settings as S
from .inference import predict_eta
from .runtime import Runtime
from .schemas import Controls, Order
from .telemetry import METRICS, log
from .util import read_json

runtime = Runtime()


@asynccontextmanager
async def lifespan(app):
    runtime.start()
    yield
    runtime.close()


app = FastAPI(title="SwiftFleet local lab", lifespan=lifespan)


class Limiter:
    def __init__(self):
        self.lock = threading.Lock()
        self.tokens, self.updated = 20.0, time.monotonic()

    def allow(self, rate):
        with self.lock:
            now = time.monotonic()
            self.tokens = min(rate, self.tokens + (now-self.updated)*rate)
            self.updated = now
            if self.tokens < 1:
                return False
            self.tokens -= 1
            return True


limiter = Limiter()


@app.middleware("http")
async def observe(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    if request.url.path == "/orders" and request.method == "POST":
        METRICS.observe_request(response.status_code, time.perf_counter()-start)
    return response


def admin(x_admin_token: Annotated[str | None, Header()] = None):
    expected = os.getenv("ADMIN_TOKEN", "")
    if not expected or not hmac.compare_digest(expected, x_admin_token or ""):
        raise HTTPException(403, "Admin token required")


@app.get("/health")
def health():
    with db.connect() as conn:
        conn.execute("SELECT 1")
    return {"status": "up", "transport": S.TRANSPORT}


@app.get("/ready")
def ready():
    status = runtime.status()
    # Kafka outages can be buffered, but readiness marks degraded service honestly.
    ok = status["kafka_healthy"] and status["pending"] < status["controls"]["max_pending"]
    return Response(json.dumps({"ready": ok}), status_code=200 if ok else 503, media_type="application/json")


@app.get("/deals")
def deals(lat: float = Query(52.520, ge=-90, le=90), lon: float = Query(13.405, ge=-180, le=180),
          radius_km: float = Query(5, ge=.1, le=10)):
    result = []
    for merchant in catalog.merchants():
        distance = catalog.haversine(lat, lon, merchant["lat"], merchant["lon"])
        if distance <= radius_km:
            result.append({**merchant, "distance_km": round(distance, 2),
                           "menus": [m for m in catalog.menus() if m["merchant_id"] == merchant["merchant_id"]]})
    return {"sale_enabled": db.controls()["sale_enabled"], "ride_discount_pct": 15 if db.controls()["sale_enabled"] else 0,
            "merchants": sorted(result, key=lambda m: m["distance_km"])}


@app.post("/orders", status_code=202)
def create_order(order: Order, response: Response,
                 idempotency_key: Annotated[str, Header(min_length=8, max_length=80)]):
    payload = order.model_dump()
    try:
        cached = db.existing(idempotency_key, payload)
        if cached:
            response.headers["X-Idempotent-Replay"] = "true"
            return cached
        cfg = db.controls()
        quoted = catalog.quote(payload, cfg["sale_enabled"])
        if not limiter.allow(cfg["rate_limit_rps"]):
            raise HTTPException(429, "Admission rate exceeded", headers={"Retry-After": "1"})
        result, created = db.accept(idempotency_key, payload, quoted, S.TRANSPORT, predict_eta(payload))
        if created:
            log("order_accepted", order_id=result["order_id"], service=payload["service"], transport=S.TRANSPORT)
        return result
    except db.QueueFull as exc:
        raise HTTPException(429, str(exc), headers={"Retry-After": "2"}) from exc
    except ValueError as exc:
        raise HTTPException(409 if "Idempotency" in str(exc) else 422, str(exc)) from exc


@app.get("/orders/{order_id}")
def get_order(order_id: str):
    with db.connect() as conn:
        row = conn.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Unknown order")
    return {**json.loads(row["response"]), "status": row["status"], "attempts": row["attempts"]}


@app.get("/status")
def status():
    return {**runtime.status(), "pipeline": read_json(S.REPORTS / "pipeline.json", {}),
            "assistant": read_json(S.REPORTS / "assistant.json", {}),
            "eta_model": read_json(S.MODELS / "eta_champion.json", {})}


@app.get("/metrics")
def metrics():
    return Response(METRICS.render(runtime.status()), media_type="text/plain; version=0.0.4")


@app.post("/control", dependencies=[Depends(admin)])
def control(patch: Controls, x_actor: Annotated[str, Header()] = "operator"):
    return db.update_controls(patch.model_dump(exclude_none=True), actor=x_actor[:40])


@app.get("/tickets")
def tickets():
    with db.connect() as conn:
        return [{**dict(r), "body": json.loads(r["body"])} for r in conn.execute("SELECT * FROM tickets ORDER BY updated DESC LIMIT 100")]


@app.get("/audit")
def audit():
    with db.connect() as conn:
        return [{**dict(r), "body": json.loads(r["body"])} for r in conn.execute("SELECT * FROM audit ORDER BY id DESC LIMIT 50")]
