#!/usr/bin/env python3
"""One entry point; heavy libraries are imported only for the selected command."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ.setdefault(key, "1")
os.environ.setdefault("PYTHONHASHSEED", "42")
os.environ["PYTHONPATH"] = str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", "")
if (ROOT / ".env").exists():
    for line in (ROOT / ".env").read_text().splitlines():
        if line.strip() and not line.lstrip().startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def main():
    parser = argparse.ArgumentParser(description="SwiftFleet local delivery, DevOps, ML and AIOps lab")
    parser.add_argument("command", choices=["init", "generate", "validate", "train", "forecast", "api", "dashboard",
                         "simulate", "assistant", "mlflow", "control", "wait-drain", "kafka-init", "kafka-poison", "rollback", "test"])
    ns, rest = parser.parse_known_args()
    cmd = ns.command
    if cmd == "init":
        path = ROOT / ".env"
        if not path.exists():
            path.write_text(f"ADMIN_TOKEN={secrets.token_hex(24)}\nTRANSPORT=sqlite\n")
            path.chmod(0o600)
        from swiftfleet import db
        db.init()
        print("Initialized. Keep .env local. Existing data was preserved.")
    elif cmd in ("generate", "simulate", "assistant", "forecast"):
        import importlib
        importlib.import_module("swiftfleet."+cmd).main(rest)
    elif cmd == "validate":
        from swiftfleet.validate import validate
        validate()
    elif cmd == "train":
        from swiftfleet.ml import train
        train()
    elif cmd == "api":
        from swiftfleet import settings as S
        ap = argparse.ArgumentParser()
        ap.add_argument("--host", default="127.0.0.1")
        opts = ap.parse_args(rest)
        import uvicorn
        uvicorn.run("swiftfleet.api:app", host=opts.host, port=8000, workers=1, access_log=False)
    elif cmd == "dashboard":
        sys.exit(subprocess.call([sys.executable, "-m", "streamlit", "run", "swiftfleet/dashboard.py",
                                 "--server.address", "127.0.0.1", "--server.port", "8501", "--browser.gatherUsageStats", "false"]))
    elif cmd == "mlflow":
        from swiftfleet import settings as S
        S.directories()
        sys.exit(subprocess.call([sys.executable, "-m", "mlflow", "server", "--backend-store-uri", S.tracking_uri(),
                                 "--default-artifact-root", (S.DATA / "mlartifacts").as_uri(), "--no-serve-artifacts",
                                 "--host", "127.0.0.1", "--port", "5000", "--workers", "1"]))
    elif cmd == "control":
        from swiftfleet import db, settings as S
        from swiftfleet.util import http, admin_headers
        ap = argparse.ArgumentParser()
        ap.add_argument("--workers", type=int)
        ap.add_argument("--delay-ms", type=int)
        ap.add_argument("--rps", type=int)
        ap.add_argument("--reset", action="store_true")
        group = ap.add_mutually_exclusive_group()
        group.add_argument("--pause", action="store_true")
        group.add_argument("--resume", action="store_true")
        opts = ap.parse_args(rest)
        patch = dict(db.DEFAULT_CONTROLS) if opts.reset else {}
        for arg, key in [("workers", "workers"), ("delay_ms", "worker_delay_ms"), ("rps", "rate_limit_rps")]:
            if getattr(opts, arg) is not None:
                patch[key] = getattr(opts, arg)
        if opts.pause or opts.resume:
            patch["paused"] = opts.pause
        code, result = http(S.API + "/control", patch, admin_headers())
        print(json.dumps(result, indent=2))
        if code != 200:
            sys.exit(1)
    elif cmd == "wait-drain":
        from swiftfleet import settings as S
        from swiftfleet.util import http
        ap = argparse.ArgumentParser()
        ap.add_argument("--timeout", type=int, default=180)
        opts = ap.parse_args(rest)
        deadline = time.monotonic()+opts.timeout
        while time.monotonic() < deadline:
            code, status = http(S.API + "/status")
            if code == 200 and status["pending"] == 0 and status["unpublished"] == 0:
                print("Accepted queue and outbox drained.")
                return
            time.sleep(2)
        raise TimeoutError("Queue did not drain; inspect paused workers, delay and broker health")
    elif cmd == "kafka-init":
        from confluent_kafka.admin import AdminClient, NewTopic
        from confluent_kafka import KafkaException, KafkaError
        from swiftfleet import settings as S
        client = AdminClient({"bootstrap.servers": S.KAFKA})
        futures = client.create_topics([NewTopic(S.TOPIC, num_partitions=4, replication_factor=1,
                            config={"retention.ms": "86400000", "retention.bytes": "67108864"})], request_timeout=20)
        for name, future in futures.items():
            try:
                future.result()
                print(f"Created {name}")
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
                print(f"Already exists: {name}")
    elif cmd == "kafka-poison":
        from confluent_kafka import Producer
        from swiftfleet import settings as S
        producer = Producer({"bootstrap.servers": S.KAFKA})
        errors = []
        producer.produce(S.TOPIC, key=b"intentional-poison", value=b"this is deliberately invalid JSON",
                         on_delivery=lambda error, message: errors.append(str(error)) if error else None)
        if producer.flush(10) or errors:
            raise RuntimeError(f"Poison event was not delivered: {errors}")
        print("Sent one deliberate invalid event. Inspect the local dead_letters table.")
    elif cmd == "rollback":
        from swiftfleet.ml import rollback
        ap = argparse.ArgumentParser()
        ap.add_argument("name", choices=["eta", "forecast"])
        rollback(ap.parse_args(rest).name)
    elif cmd == "test":
        sys.exit(subprocess.call([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"]))


if __name__ == "__main__":
    main()
