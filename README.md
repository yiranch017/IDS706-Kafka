# AppPulse: Live App Activity and Slowdown Detection

**Public dashboard:** [AppPulse on Azure](http://apppulse-kafka-yiran.westus2.cloudapp.azure.com/).

[![AppPulse checks](https://github.com/yiranch017/IDS706-Kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/yiranch017/IDS706-Kafka/actions/workflows/ci.yml)

AppPulse monitors activity and performance on a fictional app across web, iOS, and Android. I built the project around a practical product question: can a team recognize a platform slowdown while users are experiencing it? The pipeline streams synthetic app requests through Apache Kafka, stores the events in PostgreSQL, and presents activity, response times, and model-based alerts in Streamlit.

The data are simulated. Incident labels describe deliberately generated slowdowns and are used only to evaluate the detector.

## Architecture

```mermaid
flowchart TD
    A["Synthetic app sessions"] --> B["Python producer"]
    B --> C["Kafka: app-events"]
    C --> D["Storage consumer"]
    C --> E["Analytics consumer"]
    D --> F["PostgreSQL: raw_events"]
    E --> G["PostgreSQL: window_metrics and state"]
    F --> H["Streamlit dashboard"]
    G --> H
```

The topic has three partitions. I use **platform as the message key** so all requests from one platform remain in partition order, which preserves the sequence used by its time-series model. Different platforms may share a partition. The partition count remains fixed while a run is active.

The storage consumer uses group `apppulse-storage-v1`; the analytics consumer uses `apppulse-analytics-v1`. Separate groups allow both consumers to receive every event. The dashboard queries PostgreSQL on a three-second refresh interval. Completed analytics windows update approximately every ten seconds.

## Data source

The producer emits approximately ten requests per second by default and continues until stopped. Sessions progress through home, search, details, and save requests. Platforms have different traffic shares and baseline response times; feature complexity and lognormal noise also affect latency. A small, gradual change in the baseline creates temporal variation.

| Field | Meaning |
|---|---|
| `event_id` | Unique UUID; also the database deduplication key |
| `event_time` | Timezone-aware UTC event timestamp |
| `session_id` | Identifier linking requests within a synthetic session |
| `platform` | Web, iOS, or Android |
| `feature` | Home, search, details, or save |
| `event_type` | Request type associated with the feature |
| `response_time_ms` | Positive request duration in milliseconds |
| `success` | Whether the request succeeded |
| `incident` | Synthetic incident label, reserved for evaluation |
| `run_id` | Identifier for one producer run |
| `sequence` | Increasing request number within a run |

The generator uses a configurable random seed. Each live run has a new UUID, which prevents an ordinary producer restart from reusing event IDs. The evaluation script fixes both seed and run ID for reproducibility.

Slowdowns follow a repeating ten-minute scenario: Android at minutes 3:00–3:40, web at 6:00–6:40, and iOS at 8:00–8:30. During an incident, the affected platform's request latency increases by a factor of 3.5 and its error probability increases from 1.5% to 16%. These are demonstration settings, not estimates of real app behavior.

## Stream processing and additional functionality

The analytics consumer calculates completed ten-second event-time windows for each platform. It stores request counts, mean response time, and error counts in `window_metrics`. An open window closes when the next event from that platform arrives in a later window. Empty windows are omitted; the final open window remains unscored if the stream stops.

For the additional functionality, I implemented a sequential forecasting and anomaly-detection model. It maintains an exponentially smoothed estimate of log response time separately for each platform:

\[
\widehat{y}_t = \exp(\ell_{t-1}), \qquad
\ell_t = \ell_{t-1} + 0.15\left(\log y_t-\ell_{t-1}\right).
\]

The forecast for a completed window uses only earlier observations. Its upper alert threshold is based on exponentially weighted prior forecast-error variance, with a minimum log margin to avoid reacting to small changes. Alerts begin after twelve warm-up windows. When an observation exceeds the threshold, the baseline remains unchanged; this prevents an ongoing slowdown from immediately being learned as normal. The implementation targets unusually high latency, so it does not flag unusually fast responses.

The model receives the observed mean latency as its sole input. It does not receive the incident label, platform-specific incident schedule, or future observations. The window's evaluation label is positive when at least half its events are incident-labeled. Mixed boundary windows can therefore introduce disagreement between an alert and the evaluation label.

Model state, the open window, processed event IDs, and completed results are committed transactionally to PostgreSQL. Both consumers commit Kafka offsets only after a successful database transaction. If a message is delivered again, its event ID prevents duplicate storage or a second model update. This provides at-least-once delivery with idempotent database effects; it does not claim a distributed exactly-once transaction between Kafka and PostgreSQL.

The deployment uses one producer and one analytics worker. Restarting that worker preserves its state; restarting the producer starts a new run with a fresh warm-up period. Scaling producers or analytics workers would require additional coordination and event-time handling.

## Dashboard

The dashboard includes four summary values: events in the selected range, events in the last minute, average response time, and error rate. Three core charts show activity over time, feature usage, and response time by platform. Additional panels compare observed latency with the sequential forecast and threshold, mark alerts, list detected windows, and report precision and recall against synthetic labels. Platform and history filters apply throughout the display.

A freshness indicator shows when the latest event arrived. If the stream pauses, the dashboard reports stale data. During model warm-up, the interface explains why alerts are not yet available.

## Run locally

Docker with Compose is required. All application dependencies run inside containers; Python 3.12 is used by the application image.

Create a local configuration and generate an alphanumeric database password:

```bash
cp .env.example .env
python3 -c 'import pathlib,secrets; p=pathlib.Path(".env"); p.write_text(p.read_text().replace("POSTGRES_PASSWORD=", "POSTGRES_PASSWORD=" + secrets.token_hex(24), 1))'
```

This setup command is intended for a new `.env` file. The file is excluded from version control. An alphanumeric password avoids URL-encoding issues in the internal database connection string.

Start the complete pipeline with one command:

```bash
docker compose up --build -d --wait
```

Open [the local dashboard](http://localhost:8501). Kafka and PostgreSQL are available only within the Compose network. The dashboard port binds to the local host by default. The first image download and build may take several minutes.

```bash
# Follow producer and consumer activity.
docker compose logs -f producer storage analytics

# Inspect the growing raw-event table.
docker compose exec postgres psql -U apppulse -d apppulse -c 'SELECT count(*) FROM raw_events;'

# Stop containers while preserving named volumes.
docker compose down
```

The schema is initialized when a fresh PostgreSQL volume starts. Named volumes preserve database records and Kafka logs across ordinary container restarts. `SEED` and `EVENT_INTERVAL` can be changed in `.env`; the default interval is 0.1 seconds. A slower interval produces fewer observations per window.

## Validation and results

The dependency-free core tests cover event schema and IDs, reproducibility, invalid values, time ordering, model warm-up, forecasts based on prior observations, incident-label separation, state recovery, run resets, and synthetic incident detection.

```bash
python3 -m unittest discover -s tests -v
python3 -m scripts.evaluate
```

The offline evaluation uses the actual event generator, window processor, and forecasting logic. It simulates twenty minutes for each of three seeds, with 12,000 events per trial. Windows are processed chronologically and the last open window is excluded. Parameters remain fixed across all trials. This is a controlled simulator check, not validation against an independent real-world dataset.

| Seed | Scored windows | True positives | False positives | False negatives | Precision | Recall |
|---|---:|---:|---:|---:|---:|---:|
| 7 | 321 | 22 | 0 | 0 | 100% | 100% |
| 42 | 321 | 22 | 0 | 0 | 100% | 100% |
| 2026 | 321 | 22 | 0 | 0 | 100% | 100% |

I also compared the model with a persistence baseline that predicts the previous window's mean latency. For seed 42, the model's mean absolute error on normal windows was **8.855 ms**, compared with **23.906 ms** for persistence. Across all scored windows, including incidents, the model's error was **49.069 ms**, compared with **35.264 ms** for persistence. The detector intentionally retains the normal baseline during a slowdown, while persistence adapts quickly to the high latency. This explains why successful incident detection does not imply the lowest overall forecasting error.

Complete results are stored in [reports/model_evaluation.json](reports/model_evaluation.json). Normal windows include recovery immediately after an incident, when the persistence forecast can still be high. Large, deliberately generated incidents are relatively easy to distinguish from normal noise. Smaller slowdowns, changing traffic composition, permanent changes in latency, and real-world missing or late events would require further evaluation.

### Live acceptance check

With the services running:

```bash
docker compose exec -T dashboard python -m scripts.verify_live --seconds 310
docker compose exec -T dashboard python -m scripts.verify_dashboard
docker compose restart storage analytics
docker compose exec -T dashboard python -m scripts.verify_restart
```

The live check requires at least five minutes of continued database growth, fresh events, a source-to-database 95th-percentile latency below five seconds, completed model results, a synthetic incident alert, and safe duplicate redelivery. Run it during a fresh producer run so the first incident occurs within the observation period. The recovery check confirms that both consumers continue making progress after restarting. The dashboard should also be observed in a browser to confirm that charts refresh without manual reload.

GitHub Actions contains separate core-test and Docker integration jobs. The integration job runs the five-minute acceptance check, renders the dashboard against the live database with Streamlit AppTest, exercises its platform filter, and checks consumer recovery. AppTest validates the application output; it does not replace a visual browser inspection or verify timed refresh in a browser session.

**Verification status:** Both jobs passed in the [GitHub Actions verification run](https://github.com/yiranch017/IDS706-Kafka/actions/runs/46176107935) for commit `04a4e13`, including the shared-image startup fix used on Azure. Ten core tests and all three offline simulation trials passed. The real Kafka/PostgreSQL stack ran continuously for 310 seconds, added 3,090 rows, and recorded a 95th-percentile source-to-database latency of 0.0083794 seconds. It produced 96 completed windows, including 60 scored windows and five alerts. Duplicate redelivery, dashboard rendering, platform filters, and consumer recovery all passed. Detailed evidence is stored in [reports/live_verification.json](reports/live_verification.json).

The [public deployment check](https://github.com/yiranch017/IDS706-Kafka/actions/runs/46176505142) passed on November 28, 2026 at 18:33 UTC. The Azure endpoint returned HTTP 200, its Streamlit health response was `ok`, and its root page returned Streamlit HTML. Results are recorded in [reports/public_verification.json](reports/public_verification.json).

I also opened the public dashboard in a browser and observed its charts and event count updating automatically over approximately ten seconds, without manually reloading the page. This manual check confirms the visible live display. The measured ingestion latency describes the GitHub runner; it does not measure a public browser's display latency. The automated public check verifies HTTP health and HTML only.

## Deployment

I provisioned an Ubuntu Server 24.04 VM in Azure West US 2 using the Standard B2als v2 size (two virtual CPUs and 4 GiB RAM). The VM runs the complete Compose pipeline: Kafka, PostgreSQL, the producer, both consumers, and Streamlit. Nginx forwards public HTTP port 80 to Streamlit on the VM's loopback interface. Kafka, PostgreSQL, and SSH have no public inbound ports.

The endpoint serves synthetic demonstration data over HTTP. It has no account sign-in or personal information. The database password is generated privately on the VM and excluded from version control. The systemd service starts the stack after a reboot, and named volumes preserve application state. The application image is built once and shared by its four services to avoid competing exports to the same image tag.

The provisioning configuration and operational checks are documented in [deploy/README.md](deploy/README.md). I keep the VM running during grading. VM compute, disk, and public IP charges consume Azure student credit; resources can be removed after grading when they are no longer needed.

## Project files

| Path | Purpose |
|---|---|
| `apppulse/events.py` | Synthetic session generator and event validation |
| `apppulse/producer.py` | Continuous Kafka producer |
| `apppulse/consumer.py` | Storage and analytics consumer entry point |
| `apppulse/database.py` | Transactional storage, deduplication, and state persistence |
| `apppulse/processing.py` | Event-time window aggregation |
| `apppulse/model.py` | Sequential forecast and anomaly scoring |
| `apppulse/dashboard.py` | Live Streamlit interface |
| `sql/001_schema.sql` | Database tables and indexes |
| `scripts/` | Offline evaluation and live acceptance checks |
| `tests/` | Core behavior tests |
| `docker-compose.yml` | Complete service setup |
| `.github/workflows/ci.yml` | Core and integration checks |
| `.github/workflows/public-deployment.yml` | Public endpoint health and HTML check |
| `deploy/` | Azure provisioning and operations |

## References

- [Apache Kafka Docker documentation](https://kafka.apache.org/41/getting-started/docker/)
- [Confluent Python client documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Psycopg transaction management](https://www.psycopg.org/psycopg3/docs/basic/transactions.html)
- [Streamlit timed fragments](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment)
- [Statsmodels exponential smoothing examples](https://www.statsmodels.org/stable/examples/notebooks/generated/exponential_smoothing.html)

The forecasting update is implemented directly in Python so the state and scoring order are explicit.
