import collections
import json
import threading
import time


def log(event, **fields):
    print(json.dumps({"time": time.time(), "event": event, **fields}), flush=True)


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.requests = collections.Counter()
        self.api_times = collections.deque(maxlen=1000)
        self.dispatch_times = collections.deque(maxlen=1000)
        self.completed = 0
        self.buckets = {b: 0 for b in (.005, .01, .025, .05, .1, .25, .5, 1, 2, 5)}
        self.count, self.total = 0, 0.0

    def observe_request(self, status, seconds):
        with self.lock:
            self.requests[str(status)] += 1
            self.api_times.append(seconds)
            self.count += 1
            self.total += seconds
            for bound in self.buckets:
                if seconds <= bound:
                    self.buckets[bound] += 1

    def observe_completion(self, seconds):
        with self.lock:
            self.completed += 1
            self.dispatch_times.append(seconds)

    def summary(self):
        with self.lock:
            def p95(values):
                return sorted(values)[min(len(values)-1, int(len(values)*.95))] if values else 0
            return {"requests": dict(self.requests), "api_p95_seconds": p95(self.api_times),
                    "dispatch_p95_seconds": p95(self.dispatch_times), "completed_since_start": self.completed}

    def render(self, status):
        lines = ["# TYPE swiftfleet_http_requests_total counter"]
        with self.lock:
            for code, value in sorted(self.requests.items()):
                lines.append(f'swiftfleet_http_requests_total{{status="{code}"}} {value}')
            lines.append("# TYPE swiftfleet_http_duration_seconds histogram")
            for bound, value in self.buckets.items():
                lines.append(f'swiftfleet_http_duration_seconds_bucket{{le="{bound}"}} {value}')
            lines += [f'swiftfleet_http_duration_seconds_bucket{{le="+Inf"}} {self.count}',
                      f'swiftfleet_http_duration_seconds_sum {self.total}',
                      f'swiftfleet_http_duration_seconds_count {self.count}',
                      '# TYPE swiftfleet_completed_total counter',
                      f'swiftfleet_completed_total {self.completed}']
        values = {"pending": status["pending"], "oldest_pending_seconds": status["oldest_pending_seconds"],
                  "outbox_pending": status["unpublished"], "dead_letters": status["dead_letters"],
                  "kafka_lag": status["kafka_lag"], "kafka_healthy": int(status["kafka_healthy"]),
                  "workers": status["controls"]["workers"], "rss_bytes": status["rss_bytes"],
                  "cpu_percent": status["cpu_percent"], "dispatch_p95_seconds": status["dispatch_p95_seconds"]}
        for name, value in values.items():
            lines += [f"# TYPE swiftfleet_{name} gauge", f"swiftfleet_{name} {value}"]
        return "\n".join(lines) + "\n"


METRICS = Metrics()
