import argparse
import collections
import concurrent.futures
import json
import random
import time
import uuid
from . import catalog, settings as S
from .util import atomic_json, http


def sample_request(rng, drift=False):
    service = "food" if rng.random() < .65 else "ride"
    merchant = rng.choice(catalog.merchants())
    request = {"service": service, "zone": merchant["zone"], "customer_id": f"C{rng.randrange(2000):04d}",
               "vehicle": rng.choices(["bike", "scooter", "car", "walk"], [.5, .25, .2, .05])[0] if service == "food" else "car",
               "distance_km": round(min(35, max(.2, rng.gammavariate(2, 1.7 if service == "food" else 3))) * (1 if not drift else 1.1), 2),
               "traffic_index": round(min(1, max(0, rng.gauss(.5 if not drift else .95, .1))), 3),
               "quantity": rng.randint(1, 2) if service == "food" else 1}
    if service == "food":
        request.update(merchant_id=merchant["merchant_id"], menu_id=f"{merchant['merchant_id']}-{rng.randint(1,3)}")
    return request


def send(request, retry):
    key = str(uuid.uuid4())
    attempts = []
    start = time.monotonic()
    for attempt in range(3 if retry else 1):
        try:
            code, body = http(S.API + "/orders", request, {"Idempotency-Key": key}, timeout=5)
        except Exception as exc:
            code, body = 0, {"detail": str(exc)[:100]}
        attempts.append(code)
        if code not in (0, 429, 503):
            break
        if retry and attempt < 2:
            # Honor the demo's 1/2-second Retry-After policy, then add jitter.
            time.sleep(2 * 2**attempt + random.random())
    return {"code": code, "attempts": attempts, "seconds": time.monotonic()-start, "body": body}


def main(args=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["normal", "black-friday"], default="black-friday")
    parser.add_argument("--duration", type=int, default=60, help="Seconds per burst (normal uses this duration too)")
    parser.add_argument("--rps", type=float, help="Override burst/normal request rate")
    parser.add_argument("--retry", action="store_true")
    parser.add_argument("--drift", action="store_true")
    ns = parser.parse_args(args)
    if ns.duration < 1 or ns.duration > 600 or (ns.rps is not None and not 0 < ns.rps <= 100):
        parser.error("duration 1..600; rps >0 and <=100")
    code, _ = http(S.API + "/health")
    if code != 200:
        raise RuntimeError("Start the API first")
    phases = [("normal", ns.duration, ns.rps or 4)] if ns.scenario == "normal" else [
        ("warmup", 20, 4), ("black_friday", ns.duration, ns.rps or 45), ("recovery", 30, 2)]
    rng, futures = random.Random(42), set()
    outcomes, attempts = collections.Counter(), collections.Counter()
    durations, accepted = [], set()
    scheduled, dropped = 0, 0
    started = time.time()

    def collect(done):
        for future in done:
            result = future.result()
            outcomes[str(result["code"])] += 1
            attempts.update(str(code) for code in result["attempts"])
            durations.append(result["seconds"])
            if result["code"] == 202:
                accepted.add(result["body"]["order_id"])

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        for name, duration, rps in phases:
            print(f"{name}: offered {rps} new orders/sec for {duration} seconds", flush=True)
            deadline, next_at = time.monotonic()+duration, time.monotonic()
            while time.monotonic() < deadline:
                done = {f for f in futures if f.done()}
                collect(done)
                futures -= done
                if time.monotonic() < next_at:
                    time.sleep(min(.01, next_at-time.monotonic()))
                    continue
                scheduled += 1
                if len(futures) < 64:
                    futures.add(pool.submit(send, sample_request(rng, ns.drift), ns.retry))
                else:
                    dropped += 1
                next_at += 1/rps
            print(json.dumps({"phase": name, "outcomes_so_far": dict(outcomes)}), flush=True)
        collect(concurrent.futures.as_completed(futures))
    elapsed = time.time()-started
    result = {"started": started, "elapsed_seconds": elapsed, "scenario": ns.scenario,
              "offered_new_orders": scheduled, "client_capacity_drops": dropped,
              "final_request_outcomes": dict(outcomes), "http_attempts": dict(attempts),
              "unique_accepted_orders": len(accepted),
              "client_p95_seconds_including_retries": sorted(durations)[int(.95*(len(durations)-1))] if durations else 0,
              "end_status": http(S.API + "/status")[1]}
    path = S.REPORTS / f"load_{int(started)}.json"
    atomic_json(path, result)
    print(json.dumps({k: v for k, v in result.items() if k != "end_status"}, indent=2))
    print(f"Report: {path}")
