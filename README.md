# A demo project about black friday sales in ecommerce
# SwiftFleet: delivery, rides, DevOps, ML and AIOps on an 8 GB PC

This is a complete **local learning demo**, with fictional data for an Uber-like
company. Customers order from hotel restaurants and kitchens, or book car rides.
Delivery partners use bicycles, scooters, cars and walking. There is no cloud
account, paid API, GPU, real payment or real customer data.

The scenario is **Black Friday, 27 November 2026**: nearby merchant menus have
20–30% discounts and rides have **15% off**. Historical timestamps are synthetic;
live traffic runs against your actual clock. All prices are in EUR integer cents.

**Start with the lightweight stage. Run the larger stages separately.** Eight GB
is enough to explore these components in stages; running all of them together
would leave too little room for your operating system. Exact capacity depends on
your i7 generation, operating system, disk and other applications.

## 1. What you will build

| Area | Implemented in this project |
|---|---|
| Business data | Customers, merchants, menus, couriers, historical food orders and rides, hourly demand, discounts and delivery duration |
| API | FastAPI, nearby offers, order validation, quotes, ETA inference, health/readiness endpoints |
| Reliability | Persistent SQLite WAL database, transactional outbox, idempotency keys, admission limits, worker leases, retry limits and local dead letters |
| Streaming | Actual Apache Kafka, one KRaft broker, four partitions, durable consumer acknowledgements |
| Orchestration | Apache Airflow DAG: data quality → train/evaluate/promote → capacity plan |
| Observability | Structured JSON logs, Prometheus metrics and alerts, 12-panel provisioned Grafana dashboard |
| ML | Hourly demand forecasting, ETA regression, seasonal/median baselines, PCA, permutation importance, MAE/RMSE/WAPE |
| MLOps | MLflow runs, artifacts, model registry aliases, validation gates, atomic serving pointers, manual rollback, drift screening |
| CPU AI | Isolation Forest anomalies, rules, TF-IDF runbook retrieval, persistent incident tickets |
| Optional LLM | A small local Ollama model writes explanations; no GPU or API key required |
| Interface | Streamlit dashboard for operations, ML, tickets, nearby offers and local controls |
| DevOps practice | Docker Compose profiles, resource limits, health checks, Dockerfile, Makefile, tests and GitHub Actions CI |

The API, workers and SQLite database run as **one Python service**. This keeps
memory low. The optional infrastructure is started independently.

```mermaid
flowchart TD
    Load["Traffic simulator"] --> API["FastAPI intake"]
    API --> DB["SQLite orders and outbox"]
    DB --> Publish["Outbox publisher"]
    Publish --> Kafka["Kafka"]
    Kafka --> Dispatch["Durable dispatch consumer"]
    Dispatch --> DB
    DB --> Workers["Bounded workers"]
    Workers --> DB
    API --> Metrics["Prometheus and Grafana"]
    API --> UI["Streamlit"]
    API --> Agent["Incident assistant"]
    Agent --> Tickets["Tickets and control audit"]
    Agent --> API
```

In SQLite mode, intake writes directly to the durable ready queue. In Kafka mode,
the event must pass through Kafka before it becomes ready for a worker.

## 2. Hardware budget and prerequisites

These are planning estimates, **not benchmarks measured on your PC**. Container
limits below are enforced; native Python process estimates are not limits.

| Stage/component | Approximate additional RAM | Run it when |
|---|---:|---|
| API + Streamlit + incident assistant | 0.6–1.5 GB | Lightweight live demo |
| Small-model training | 0.4–1 GB | Stop live load; preferably close dashboards |
| MLflow UI, one worker | 0.2–0.5 GB | Reviewing runs; optional during training |
| Kafka | 1.1 GB container limit; 384 MB JVM heap | Streaming exercise |
| Prometheus + Grafana | 600 MB combined container limit | Monitoring exercise |
| Airflow standalone | Roughly 1–2 GB plus its ML subprocess | Stop Kafka, Grafana and Ollama first |
| Optional small Ollama model | Roughly 0.6–1.5 GB beyond other processes | Stop Airflow and preferably Docker services |

Leave roughly 2.5–3 GB for the OS, browser and other applications. Docker Desktop
adds VM overhead. Do not allocate the whole 8 GB to Docker. If the PC swaps or a
container is killed for lack of memory, return to the lightweight stage.

Required:

- Linux, macOS, or **Windows with WSL2/Ubuntu**. Commands use Bash.
- Python **3.11 recommended**, or 3.12, with `venv` and `pip`.
- About 10–15 GB of free disk for environments and optional container images.
- Internet access for the initial package/image/model downloads. Normal operation
  is local afterwards.
- Docker Engine/Desktop with Compose v2 only for Kafka/Grafana/Prometheus.
- Ollama only for the optional language-model exercise.

On Windows, keep the project inside your WSL home directory, for example
`~/swiftfleet-demo`, rather than a mounted `C:` directory. Run Python and the
shell scripts inside WSL. Airflow is installed in its own environment.

The direct dependency and image versions are pinned learning targets, including
Airflow 2.11.0 and Kafka 3.9.1; they are **not claims about the latest releases**.
The requirements are direct pins, not a complete transitive hash lock.

## 3. Start here: lightweight demo

Unzip the archive and open a terminal in `swiftfleet-demo/`.

```bash
bash scripts/setup.sh core
source .venv/bin/activate
python run.py generate
python run.py validate
```

If your Python executable is named differently:

```bash
LAB_PYTHON=python3.12 bash scripts/setup.sh core
```

The setup script creates a random admin token in `.env`. Do not replace it with
the placeholder in `.env.example`. Running setup again preserves existing data.
Generation writes reproducible historical CSVs using seed 42; rerunning it
replaces those CSVs. It does not erase live orders, tickets or models.

Open **Terminal 1** in the project directory:

```bash
source .venv/bin/activate
python run.py api
```

Open **Terminal 2** in the same directory:

```bash
source .venv/bin/activate
python run.py dashboard
```

Open [Streamlit](http://localhost:8501) and
[the API documentation](http://localhost:8000/docs).

In **Terminal 3**, send a small amount of traffic:

```bash
source .venv/bin/activate
python run.py simulate --scenario normal --duration 15
python run.py wait-drain
```

You should see accepted orders, completed dispatches, quotes and ETA values.
Before training, ETA responses explicitly say `source: baseline`.
The live demo defaults to the sale being enabled even if today's date differs
from the simulated sale date.

Now run the Black Friday traffic pattern:

```bash
python run.py simulate --scenario black-friday --duration 60
python run.py wait-drain
```

This offers 4 new orders/sec for 20 seconds, 45/sec for 60 seconds, then 2/sec
for 30 seconds. Admission initially permits 20/sec with a small burst allowance.
Some requests receive **429**, which is the intended overload response.
The persistent pending queue is capped at 150. A 202 means intake persisted
the order; it does **not** mean a real delivery has already finished.

Load reports are saved as `data/reports/load_<timestamp>.json`. They distinguish
new offered requests, client-capacity drops, HTTP attempts and unique accepted
orders. They do not claim every offered customer was served.

Stop a native service with **Ctrl+C in its terminal**. No background services
are silently installed by these scripts.

## 4. Understand the data

By default the generator creates 98 days ending on the sale day. The actual
number of orders depends on the seeded Poisson simulation; hourly demand always
has `98 × 24 × 4 zones × 2 services = 18,816` rows, including zero-order hours.

| File under `data/` | Meaning |
|---|---|
| `customers.csv` | 2,000 synthetic customer IDs and home zones |
| `merchants.csv` | 12 fictional merchants with coordinates and sale discounts; four are hotel restaurants |
| `menus.csv` | 36 menu items, each linked to a merchant |
| `couriers.csv` | 120 synthetic partners distributed across zones and vehicle types |
| `historical_orders.csv` | Historical requests, assigned courier IDs, prices, discounts and synthetic completed-trip durations |
| `hourly_demand.csv` | Complete hourly counts by zone and service, planned discount and simulated weather input |
| `normal_telemetry.csv` | Explicitly synthetic normal reference data for the anomaly detector |
| `dataset.json` | Seed, date range, counts and synthetic-data declaration |
| `operations.sqlite` | Live orders, outbox, controls, tickets, audit trail and dead letters |

Zones are Mitte, Kreuzberg, Neukolln and Charlottenburg. Coordinates are illustrative.
`GET /deals` uses geographic distance to show merchants within 5 km of a default
location. Food orders must reference a menu belonging to a merchant in the order's
zone. The demo does not perform map routing or real courier assignment online.

Food discounts apply to the menu subtotal; the demo does not model tax, delivery
fees or commission settlement. Rides use `350 + 180 × distance_km` cents before
the sale discount. Discounts are rounded half up to whole cents.

The offline table's `discount_pct` is the zone/service campaign input: 25% is the
representative food promotion for forecasting. Individual merchants actually
offer 20%, 25% or 30%. This is an intentional aggregate approximation.

`rain_index` is a synthetic weather forecast input assumed available when making
a one-hour-ahead prediction. In the advance daily capacity plan, an assumed
value of 0.5 replaces that input. There is no external weather API.

Validation checks unique IDs, customer/courier/menu/merchant references, money
arithmetic, ride discounts, complete hourly coverage, and reconciliation of
hourly counts against actual generated events. It raises an error on failure.

## 5. Train ML models and use MLflow

Stop the traffic generator and close the dashboard while training on a small PC.
The API may be stopped as well; training does not depend on it.

```bash
bash scripts/setup.sh full
source .venv/bin/activate
python run.py train
python run.py forecast --date 2026-11-27
```

`full` adds MLflow and the Kafka Python client to the existing environment.
All scikit-learn models run on the CPU; numerical libraries default to one thread.
At least 35 days of generated history are required for training.

The training pipeline performs these steps:

1. Take a process lock, validate the data and write pipeline status.
2. Build hourly lag features at 1, 24 and 168 hours within each zone/service.
3. Split each dataset chronologically into 70% train, 15% validation and 15% test.
   Rows with the same split timestamp stay together.
4. Fit a small gradient boosting regressor for hourly demand. Compare it with
   the demand from the same hour one week earlier.
5. Fit a separate ETA regressor using service, vehicle, zone, distance and traffic.
   Compare it with the training-set median duration.
6. Report MAE, RMSE and WAPE on validation and the final test partition.
7. Compute permutation importance on a validation sample. Its value is the
   increase in MAE after shuffling a feature; correlated features can share importance.
8. Fit StandardScaler and two-component PCA on training data only; project held-out
   rows and report explained variance. PCA is an exploratory view, not the ETA model.
9. Fit Isolation Forest on the separate synthetic telemetry reference. Create
   distribution bins for later feature-drift checks.
10. Log parameters, metrics, examples, signatures and artifacts in MLflow.
    Register forecast and ETA model versions and set their `candidate` aliases.
11. Promote only if validation MAE beats the baseline and is no worse than 1.02
    times the incumbent's MAE on the same validation set. Update `champion` and
    atomically replace the local serving pointer. Preserve a previous pointer.

The test partition is **not used for promotion**. Do not repeatedly tune against
it and still call it an untouched test set. Validation on this synthetic world
does not establish accuracy for a real business.

One-hour-ahead holdout evaluation can use observed demand from earlier test
hours, because those hours have elapsed by the next forecast origin. It never
uses the current target. A full-day advance forecast is different: `forecast`
recursively feeds its own predictions into later lag features and uses only
actual history before the chosen date. These two results should not be compared
as if they had the same amount of information.

The first large sale is outside ordinary training conditions. Its effect can be
underestimated, especially by a model that cannot extrapolate far beyond its
training promotions. Inspect the Black Friday errors and plan capacity headroom;
the demo does not promise an accurate sale forecast.

If a candidate fails its gate, the old champion remains. On the first run, if
there is no champion, the API or capacity planner uses the documented baseline.
The dashboard shows actual metrics; no success scores are hard-coded.

Open MLflow in a separate terminal when needed:

```bash
source .venv/bin/activate
python run.py mlflow
```

Visit [MLflow](http://localhost:5000), experiment `swiftfleet-local`. Look at the
forecast and ETA runs, then their model registry aliases. SQLite stores tracking
metadata; local files store artifacts. Training logs directly to this database,
so the UI does not need to be running. Keep `data/` in place: artifact references
use its absolute local path. If you move the project, regenerate and retrain.

Restart the API/dashboard. A promoted ETA model is loaded on first use and
reloaded when the atomic serving pointer changes. A running API does not call
the MLflow server for each order.

After at least two successful promotions, manual rollback is available:

```bash
python run.py rollback eta
# Or: python run.py rollback forecast
```

Rollback updates the MLflow alias and local pointer. It is an explicit operator
action; the incident assistant never chooses model versions.

## 6. Interpret the Black Friday capacity plan

`data/reports/capacity_plan.csv` contains per-hour, per-zone, per-service forecasts.
Its illustrative courier requirement is:

```text
ceil(forecast orders/hour × average service minutes / 60 / target utilization)
```

The defaults are 30 minutes per trip and 80% utilization. For example, 100 orders
per hour require `ceil(100 × 30 / 60 / 0.8) = 63` simultaneously available partners
under this simplified assumption. Change the assumptions explicitly:

```bash
python run.py forecast --service-minutes 35 --utilization 0.75
```

Summing required partners across hours yields courier-hours, **not concurrent
headcount**. This plan ignores shift overlaps, service areas, batching, pickup
delays and vehicle eligibility. The raw courier directory is not a live supply
schedule. Use the plan to discuss those next steps rather than treating it as a
finished dispatch optimizer.

Backend capacity is a separate calculation. Two simulated workers, each taking
150 ms/order, have an ideal ceiling of about `2 / 0.15 = 13.3` dispatches/sec
before overhead. Four have about 26.7/sec. These are explanatory ceilings, not
measured benchmarks. Local worker concurrency does not create CPU or real riders.

Efficient handling in this demo comes from admission limits, a bounded durable
buffer, asynchronous processing, modest concurrency and visible overload. If
offered load remains greater than processing capacity, a queue alone cannot
solve the problem: capacity or admission must change.

## 7. Switch to actual Kafka

Stop Airflow and Ollama if they are running. Install the `full` dependencies if
you skipped the previous section. Drain outstanding work before changing transport.

```bash
python run.py wait-drain
# Then Ctrl+C in the API terminal.
bash scripts/kafka-up.sh
```

The script starts one broker, waits up to 180 seconds for health, and creates
`swiftfleet.orders.v1` with four partitions and replication factor one. The
one-time initializer gives the named Kafka volume to the broker's non-root user.

Restart the API in Kafka mode:

```bash
TRANSPORT=kafka python run.py api
```

The environment prefix overrides `.env` for this process only. Start Streamlit
and run the same traffic commands from Section 3. `TRANSPORT` is read when the
API starts; changing `.env` while it is running has no effect.

The path is now:

1. Intake commits the order and its outbox record in one SQLite transaction.
2. A background publisher sends the event with Kafka producer idempotence and
   acknowledgement settings enabled.
3. Only a successful broker acknowledgement marks the outbox row published.
4. The consumer validates the event against the persisted order, makes it ready
   in SQLite, then synchronously commits the Kafka offset.
5. Workers claim ready rows with leases and commit completion independently.

This is **at-least-once transport with idempotent database effects**, not a claim
of universal exactly-once delivery. A crash after publishing but before updating
the outbox can create a duplicate. A crash after dispatch but before offset
commit can replay an event. Both paths keep the same order identity and do not
reset completed work. Real payments would need their own idempotency contracts.

Consumer lag counts Kafka records not durably dispatched. The pending queue also
includes ready or processing work; it can be large when Kafka lag is zero.
`kafka_lag = -1` means no current partition assignment or no known lag, not zero lag.

Topic retention is one day and approximately 64 MB per partition, subject to
Kafka segment cleanup timing. Recover outages promptly. If an accepted event is
published but expires before consumption, this simple lab has no automated
reconciliation job to republish it. One broker and one local disk also provide
no machine-failure redundancy. The outbox covers broker unavailability while
the local order database is intact; it is not a replacement for backups.

To return to SQLite mode: drain the Kafka run, stop the API, then run
`TRANSPORT=sqlite python run.py api`. Do not switch transport to hide a broker
outage with accepted Kafka orders still outstanding.

## 8. Add Grafana and Prometheus

Prometheus runs in Docker and needs to reach the native API. Stop the existing API,
then start it with a container-reachable listening address:

```bash
TRANSPORT=kafka python run.py api --host 0.0.0.0
# Use TRANSPORT=sqlite here if you want monitoring without Kafka.
```

In another terminal:

```bash
docker compose --profile monitoring up -d
```

| Interface | Address / access |
|---|---|
| Streamlit | [localhost:8501](http://localhost:8501) |
| API docs | [localhost:8000/docs](http://localhost:8000/docs) |
| Prometheus | [localhost:9090](http://localhost:9090) |
| Prometheus targets | [localhost:9090/targets](http://localhost:9090/targets) |
| Prometheus alerts | [localhost:9090/alerts](http://localhost:9090/alerts) |
| Grafana | [localhost:3000](http://localhost:3000), user `admin`, password `local-demo-only` |
| MLflow, when started | [localhost:5000](http://localhost:5000) |
| Airflow, when started | [localhost:8080](http://localhost:8080), credentials printed by standalone |

Open Grafana → Dashboards → SwiftFleet → **SwiftFleet - Black Friday operations**.
The Prometheus datasource and dashboard are provisioned automatically. First
confirm the `swiftfleet` target is UP. Rates and histograms need several scrapes
and traffic before they display useful values.

Panels show attempts by response code, completions/sec, pending queue, age,
HTTP p95, outbox size, Kafka lag, process memory/CPU, dispatch p95, worker count
and dead letters. Histogram latency measures order-intake requests. Dispatch
p95 is a rolling sample of the last 1,000 completions and can remain elevated
after recovery. Neither is the synthetic customer ETA in minutes.

Prometheus alert rules are viewable in its UI. This project does not run
Alertmanager or send Slack/email notifications. The incident assistant polls
the API separately and stores local tickets.

The default API binds to loopback. `--host 0.0.0.0` exposes it on all interfaces
for Docker scraping, so use this on your local test machine with appropriate
network access controls. Other published Docker ports are bound to loopback.
Control endpoints require the generated token; this is still a learning setup,
not a publicly secured service.

## 9. CPU incident assistant: observe, then intervene

Start the API and use a separate terminal:

```bash
source .venv/bin/activate
python run.py assistant
```

Every ten seconds it checks current queue conditions, broker/outbox health,
pipeline outcomes, model freshness, recent feature distributions and optional
Isolation Forest scores. It creates or updates one open ticket per category and
attaches a retrieved local runbook. It resolves recovered conditions after
three healthy observations. API unavailability does not incorrectly resolve
conditions it can no longer observe.

The assistant works without trained models. Train first, then restart it to load
the anomaly detector. PSI drift screening needs at least 50 accepted orders in
the last 15 minutes. A PSI above 0.25 is a heuristic signal; service-mix changes
can cause alerts, and drift does not prove a model has become inaccurate.

For optional service checks, enable only services you intend to have running:

```bash
python run.py assistant --check-mlflow
# In the Airflow stage, optionally add --check-airflow.
```

Enable actual, limited intervention explicitly:

```bash
python run.py assistant --auto
```

After three consecutive backlog observations, with a healthy broker and workers
not deliberately paused, the assistant may do exactly these things:

- Increase the number of active worker slots by one, up to four.
- Once already at four slots, lower admission by five orders/sec, down to five.

It waits at least 60 seconds between successful actions and records each change
with before/after values in the audit table. These limits are enforced again by
the API. It never executes shell commands, restarts containers, unpauses a
deliberate pause, changes models or increases the queue cap. It does not
automatically restore old settings after recovery; reset them explicitly:

```bash
python run.py control --reset
```

`--once` runs one observation and is useful for a quick ticket check. Since auto
control needs three consecutive observations, a fresh `--once --auto` invocation
will not immediately change anything. Run only one assistant process at a time.

For a comparison exercise, run the Black Friday simulation with the assistant
in observation mode, drain/reset, then run it again with `--auto`. Compare the
two JSON reports and Grafana curves. Concurrency scheduling varies, so compare
trends and measured results rather than expecting identical counts.

## 10. Optional local LLM explanations

Install Ollama from its official site, stop Airflow and preferably the Docker
services, then download the small model once:

```bash
ollama pull qwen2.5:0.5b
```

Ensure the Ollama service is listening locally. On systems where it does not
start automatically, run `ollama serve` in its own terminal. Then:

```bash
python run.py assistant --llm
```

The model download is about 398 MB; runtime memory is larger. The request sets
`num_gpu=0`, two CPU threads, a 1,024-token context and at most 160 output tokens.
It asks Ollama to unload the model after the response. CPU latency varies.

The model receives incident facts and a short local runbook. Its only job is
to write a short explanation for a new ticket. It cannot execute actions, and
its output is never interpreted as a control command. If Ollama is unavailable,
the evidence and runbook still work. Small models can make incorrect claims,
so their text is labelled unverified in the dashboard.

The default assistant is CPU AI using rules, retrieval and anomaly detection;
it is not presented as an LLM when this option is disabled. LLM generation blocks
this small single-loop assistant while it completes, so use the default mode
for the clearest auto-control timing exercise.

## 11. Airflow orchestration, as a separate stage

Stop the live load and the assistant; preferably stop the dashboard and API too.
Stop Docker services to free memory:

```bash
docker compose --profile kafka --profile monitoring stop
bash scripts/setup-airflow.sh
bash scripts/airflow.sh
```

Airflow gets its own `.airflow-venv`, SQLite metadata database and
SequentialExecutor. The standalone command initializes Airflow and prints
its local login details. The web UI runs on port 8080 with one web worker.
This is a low-concurrency learning configuration.

The project's `.venv` must already have the `full` requirements, and the data
must already exist. Airflow invokes that interpreter with a BashOperator;
ML packages are not mixed into Airflow's constrained environment.

In the UI, find `swiftfleet_daily_ml`, unpause it and trigger a run. Its tasks are:

1. `data_quality`: validate existing generated CSVs.
2. `train_evaluate_promote`: run the ML pipeline, with one retry after 30 seconds.
3. `capacity_plan`: create the advance plan for the fixed Black Friday date.

`catchup=False` avoids historical backfills; only one DAG run is active at a time.
Once unpaused, it also has a daily schedule. Pause it after the exercise if you
do not want it to train every day while Airflow is running. Repeated runs use
the same fixed historical demo data; this is orchestration practice, not a live
warehouse feed. Tasks pass through files, not large XCom payloads.

Useful commands in another terminal:

```bash
bash scripts/airflow.sh dags list
bash scripts/airflow.sh dags trigger swiftfleet_daily_ml
bash scripts/airflow.sh dags list-import-errors
```

Inspect task logs and the graph in Airflow. DAG outcome callbacks write
`data/reports/airflow.json`; the assistant can check that file when restarted.
Do not trigger training manually at the same time; a file lock prevents overlap.
Ctrl+C stops standalone. Do not run this whole stage beside the Kafka + LLM stack
on an 8 GB machine.

## 12. Failure exercises and expected evidence

Run these individually. Restore the prior fault before starting another.

| Exercise | Commands | Expected evidence |
|---|---|---|
| Slow dispatch | `python run.py control --workers 1 --delay-ms 800`, then a normal 60-second simulation | Queue and oldest age rise; backlog ticket appears; auto mode can add bounded concurrency |
| Restore defaults | `python run.py control --reset`, then `python run.py wait-drain` | Queue drains; incident resolves after three healthy polls |
| Deliberate pause | `python run.py control --pause`, generate traffic, then `python run.py control --resume` | Durable backlog grows; the assistant does not undo an intentional pause |
| Broker outage | In Kafka mode, `docker compose --profile kafka stop kafka`, send modest traffic, then `docker compose --profile kafka start kafka` | Outbox grows and readiness degrades; retries publish after recovery; admission remains bounded |
| Poison event | In Kafka mode, `python run.py kafka-poison` | One local dead-letter row; consumer commits after quarantine and continues with good events |
| Feature drift | `python run.py simulate --scenario normal --duration 60 --drift` | Shifted traffic feature; PSI visible after enough accepted observations; no automatic retraining |
| MLflow unavailable | Start assistant with `--check-mlflow`, then stop MLflow UI | MLflow ticket; API still predicts from local artifacts |
| API outage | Stop API while assistant stays running, then restart with the same transport | Availability ticket; persisted orders retained; expired processing leases recover within 30 seconds |

To inspect quarantined rows without a separate database app:

```bash
python - <<'PY'
import sqlite3
with sqlite3.connect('data/operations.sqlite') as conn:
    for row in conn.execute('SELECT event_key, reason FROM dead_letters LIMIT 20'):
        print(row)
PY
```

Dead-letter alerts are cumulative and remain open until an operator investigates
and handles those records. This demo has no blind automatic replay command.

## 13. Verify, package and practise CI

```bash
python -m pip install -r requirements-dev.txt
bash scripts/check.sh
```

The tests use temporary directories and preserve your live demo data. They check
idempotent retries, conflicting input, concurrent queue limits, event replay,
crash lease recovery, failure quarantine, discounts, historical reconciliation,
lag separation, drift sample limits, API auth and local worker completion.
They also check the assistant's consecutive-observation requirement, cooldown
and refusal to override a deliberate worker pause.

If you put this folder in your own GitHub repository, the included workflow
automatically runs the checks, validates Compose configuration and checks the
Prometheus configuration with `promtool`. No GitHub repository or cloud CI is
required to run the local demo.

An optional Docker packaging exercise is included:

```bash
docker build -t swiftfleet-api:demo .
docker run --rm -p 127.0.0.1:8000:8000 \
  -e TRANSPORT=sqlite -v swiftfleet-api-data:/app/data swiftfleet-api:demo
```

This isolated image is for studying packaging. It has a separate data volume,
does not share the native dashboard/MLflow files, and has no admin token unless
you explicitly pass one. The complete low-RAM walkthrough uses native Python.
Do not start the native API and the packaged API on the same port.

What was checked while preparing this archive is documented in `VERIFICATION.md`.
The full container stack, MLflow registry flow, Airflow DAG execution and Ollama
generation must still be exercised on your machine.

## 14. Troubleshooting

| Symptom | What to check |
|---|---|
| `python3.11` not found | Install a supported Python, or set `LAB_PYTHON=python3.12` for setup |
| `venv` unavailable on Ubuntu | Install the matching Python `venv` OS package, then rerun setup |
| Missing module | Activate `.venv`; use `requirements-full.txt` for MLflow/Kafka; tests also need `requirements-dev.txt` |
| Kafka fails to start | Check `docker compose --profile kafka logs --tail 80 kafka`, port 9092 and free RAM |
| Kafka ready but no orders complete | Confirm topic creation and `TRANSPORT=kafka`; inspect outbox, assignment and logs |
| Prometheus target DOWN | Start API with `--host 0.0.0.0`; inspect host firewall and `host.docker.internal`; Docker must share the host/WSL networking route |
| Grafana has no curves | Confirm datasource/target health, generate traffic, and wait for several scrapes |
| `403` for controls | Use the same project `.env` for API, assistant and dashboard; restart a process after changing the token |
| `429` responses | Expected during overload. Lower offered rate, recover worker delay, or let bounded auto control act |
| No model is served | Inspect quality, pipeline and promotion reports; a failed gate deliberately preserves the baseline or incumbent |
| MLflow health falsely appears down | Check that its UI is actually running before enabling `--check-mlflow` |
| Airflow DAG missing | Start through `scripts/airflow.sh`, then run its `dags list-import-errors` command |
| Database locked | Run one API process and one training job. Do not use `uvicorn --workers 4` or copy an active SQLite file |
| RAM exhaustion | Stop Ollama/Airflow first, then monitoring. Use SQLite mode; do not keep training and load tests running together |
| Port already in use | Stop the previous service in its terminal. Ports are fixed for this walkthrough |

Persistent business state is local. Preserve the whole `data/` directory and
Docker volumes between runs. SQLite, tickets and model artifacts are not given
automatic retention in this small lab; disk use grows with repeated exercises.
For a backup, stop native writers before copying `data/` so WAL activity does not
leave an inconsistent snapshot.

Safe routine shutdown:

```bash
python run.py wait-drain
# Ctrl+C in API, dashboard, assistant, MLflow or Airflow terminals as applicable.
docker compose --profile kafka --profile monitoring stop
```

To remove Docker containers while retaining named volumes:

```bash
docker compose --profile kafka --profile monitoring down
```

Only for an intentional full reset: stop every native process, back up/move the
`data/` directory, then use `docker compose ... down --volumes` with both profiles.
That deletes the lab's Kafka and monitoring state. Keep the business database
and broker lifecycle together; preserving stale published flags while deleting
Kafka data can strand accepted events. Never point this demo at real services.

## 15. Where the implementation lives

| Path | Purpose |
|---|---|
| `run.py` | CLI and CPU thread defaults |
| `swiftfleet/generate.py`, `validate.py`, `catalog.py` | Synthetic business data, quality and pricing |
| `swiftfleet/db.py`, `runtime.py`, `api.py` | Durable intake, outbox, Kafka, workers and endpoints |
| `swiftfleet/features.py`, `ml.py`, `forecast.py`, `inference.py` | Features, training, capacity planning and serving |
| `swiftfleet/assistant.py`, `runbooks/` | Rules, retrieval, anomaly/drift checks, tickets and bounded actions |
| `swiftfleet/dashboard.py`, `telemetry.py` | Streamlit and Prometheus exposition |
| `swiftfleet/simulate.py` | Bounded load generator with optional idempotent retries |
| `compose.yaml`, `config/` | Kafka, monitoring, alert rules and Grafana provisioning |
| `airflow/dags/`, `scripts/airflow.sh` | Sequential scheduled pipeline |
| `tests/`, `.github/workflows/ci.yml` | Local checks and optional CI |

Production extensions would include a replicated broker cluster, PostgreSQL,
independent worker services, authentication, payment/dispatch contracts, backups,
forecast uncertainty, delayed-label accuracy monitoring, an actual supply-aware
dispatcher and realistic sustained-load tests. Kubernetes, Spark, Redis and
distributed LLM serving are deliberately outside this small-PC implementation.

## Official references used for configuration

- [Apache Kafka 3.9 Docker image](https://kafka.apache.org/39/getting-started/docker/)
- [Kafka official single-node Docker example](https://github.com/apache/kafka/blob/trunk/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml)
- [Confluent Kafka Python client API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html)
- [Airflow 2.11.0 standalone quick start and constraints](https://airflow.apache.org/docs/apache-airflow/2.11.0/start.html)
- [Airflow 2.11.0 database setup](https://airflow.apache.org/docs/apache-airflow/2.11.0/installation/setting-up-the-database.html)
- [MLflow self-hosting](https://mlflow.org/docs/latest/self-hosting/)
- [MLflow CLI artifact-serving options](https://mlflow.org/docs/latest/api_reference/cli.html)
- [Ollama generation API](https://docs.ollama.com/api/generate)
- [Small Qwen model download](https://ollama.com/library/qwen2.5:0.5b)

Some reference links track current documentation. The project pins and commands
above define this demo's intended versions; upgrade and recheck them together.
