import json
import threading
import time
import psutil
from . import db, settings as S
from .telemetry import METRICS, log


class Runtime:
    def __init__(self):
        self.stop = threading.Event()
        self.threads = []
        self.kafka_last_ok = 0
        self.kafka_lag = -1
        self.last_error = None
        self.process = psutil.Process()
        self.process.cpu_percent()
        self.cpu = 0

    def start(self):
        if S.TRANSPORT not in ("sqlite", "kafka"):
            raise ValueError("TRANSPORT must be sqlite or kafka")
        db.init()
        targets = [(self.worker, (i,)) for i in range(4)] + [(self.sampler, ())]
        if S.TRANSPORT == "kafka":
            import confluent_kafka  # Fail early with a useful missing-dependency error.
            targets += [(self.publish, ()), (self.consume, ())]
        for target, args in targets:
            thread = threading.Thread(target=target, args=args, daemon=True, name=target.__name__)
            thread.start()
            self.threads.append(thread)

    def close(self):
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=5)

    def sampler(self):
        while not self.stop.wait(2):
            self.cpu = self.process.cpu_percent()

    def status(self):
        return {**db.snapshot(), **METRICS.summary(), "controls": db.controls(), "transport": S.TRANSPORT,
                "kafka_healthy": S.TRANSPORT != "kafka" or time.time()-self.kafka_last_ok < 15,
                "kafka_lag": self.kafka_lag if S.TRANSPORT == "kafka" else 0,
                "cpu_percent": self.cpu, "rss_bytes": self.process.memory_info().rss,
                "last_error": self.last_error,
                "threads_alive": sum(t.is_alive() for t in self.threads)}

    def worker(self, index):
        while not self.stop.is_set():
            row = None
            try:
                cfg = db.controls()
                if cfg["paused"] or index >= cfg["workers"]:
                    self.stop.wait(.2)
                    continue
                row = db.claim()
                if not row:
                    self.stop.wait(.1)
                    continue
                # Accelerated dispatch simulation, NOT minutes of real-world travel.
                if self.stop.wait(cfg["worker_delay_ms"] / 1000):
                    break
                seconds = db.complete(row["id"])
                if seconds is not None:
                    METRICS.observe_completion(seconds)
                    log("order_completed", order_id=row["id"], dispatch_seconds=round(seconds, 3))
            except Exception as error:
                self.last_error = str(error)[:300]
                log("worker_error", error=self.last_error)
                if row:
                    db.release_failed(row["id"], error)
                self.stop.wait(1)

    def publish(self):
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": S.KAFKA, "enable.idempotence": True, "acks": "all",
                             "linger.ms": 10, "compression.type": "gzip", "message.timeout.ms": 10000,
                             "queue.buffering.max.kbytes": 4096})
        inflight = set()

        def delivered(oid, error):
            inflight.discard(oid)
            if error:
                self.last_error = str(error)[:300]
                return
            try:
                with db.connect() as conn:
                    conn.execute("UPDATE outbox SET published=1 WHERE id=?", (oid,))
                self.kafka_last_ok = time.time()
            except Exception as exc:
                # Leaving the outbox pending causes a safe duplicate on retry.
                self.last_error = str(exc)[:300]

        while not self.stop.is_set():
            try:
                with db.connect() as conn:
                    rows = conn.execute("SELECT id,payload FROM outbox WHERE published=0 LIMIT 100").fetchall()
                for row in rows:
                    if row["id"] in inflight:
                        continue
                    oid = row["id"]
                    producer.produce(S.TOPIC, key=oid.encode(), value=row["payload"].encode(),
                                     on_delivery=lambda err, msg, oid=oid: delivered(oid, err))
                    inflight.add(oid)
                producer.poll(.1)
                if not rows:
                    self.stop.wait(.1)
            except Exception as exc:
                self.last_error = str(exc)[:300]
                producer.poll(.2)
                self.stop.wait(1)
        producer.flush(3)

    def consume(self):
        from confluent_kafka import Consumer
        consumer = Consumer({"bootstrap.servers": S.KAFKA, "group.id": S.GROUP,
                             "enable.auto.commit": False, "enable.auto.offset.store": False,
                             "auto.offset.reset": "earliest", "queued.max.messages.kbytes": 4096})
        consumer.subscribe([S.TOPIC])
        last_check = 0
        try:
            while not self.stop.is_set():
                try:
                    message = consumer.poll(.5)
                    if message is not None:
                        if message.error():
                            raise RuntimeError(message.error())
                        raw = (message.value() or b"").decode(errors="replace")
                        try:
                            db.dispatch_event(json.loads(raw))
                        except (ValueError, TypeError) as error:
                            # Durable LOCAL dead-letter table is written before committing poison events.
                            db.quarantine(f"{message.topic()}:{message.partition()}:{message.offset()}", raw, error)
                        # Database failures escape above: never acknowledge an unpersisted effect.
                        consumer.commit(message=message, asynchronous=False)
                    if time.time()-last_check > 5:
                        metadata = consumer.list_topics(topic=S.TOPIC, timeout=2)
                        if metadata.topics[S.TOPIC].error:
                            raise RuntimeError(metadata.topics[S.TOPIC].error)
                        assignment = consumer.assignment()
                        lag = 0
                        for part in consumer.committed(assignment, timeout=2) if assignment else []:
                            low, high = consumer.get_watermark_offsets(part, timeout=2)
                            lag += max(0, high - max(low, part.offset))
                        self.kafka_lag = lag if assignment else -1
                        self.kafka_last_ok = time.time()
                        last_check = time.time()
                except Exception as error:
                    self.last_error = str(error)[:300]
                    self.stop.wait(1)
                    # An uncommitted record is replayed after reconnect/restart. Re-subscribe from committed offsets.
                    consumer.unsubscribe()
                    consumer.subscribe([S.TOPIC])
        finally:
            consumer.close()
