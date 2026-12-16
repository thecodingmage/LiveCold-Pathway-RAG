# LiveCold

LiveCold is a real-time cold-chain monitoring and decision-support application. It combines MQTT sensor streams, anomaly filtering, shipment risk evaluation, diversion recommendations, a Flask dashboard, and Pathway-powered SOP retrieval.

## Components

- `main.py` dispatches the available pipeline, dashboard, and simulator commands.
- `pipeline/` contains MQTT processing, Pathway streaming/RAG, and metrics workflows.
- `core/` provides anomaly detection, hub management, SOP parsing, and notifications.
- `decision_engine/` evaluates risk, diversion costs, and operational metrics.
- `sim/` generates temperature, GPS, reefer, and door/shock events.
- `dashboard/` serves the operator and driver interfaces.
- `data/` contains sample CSV inputs; `watched_docs/` contains the SOP source document.

## Requirements

Python 3.11 or newer, an MQTT broker for live sensor workflows, and a Google API key for LLM-backed responses. Install dependencies in an isolated environment:

```sh
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-slim.txt
```

For LLM-backed features, place credentials in an untracked `.env` file, for example `GOOGLE_API_KEY=...`. Never commit real credentials. Set `MQTT_HOST` to the broker hostname; it defaults to `localhost` in local execution and to the Compose service name in the container stack.

## Run locally

Start an MQTT broker configured with `mosquitto.conf`, then use separate terminals:

```sh
python main.py mqtt
python main.py dashboard
python main.py sim-all
```

Optional workflows include `python main.py rag`, `python main.py rag-v2`, `python main.py pathway-bridge`, `python main.py metrics`, and `python main.py full`. The dashboard listens on port 5050 and the RAG service on port 8765. Run `python main.py` to see the command dispatcher help.

## Container stack

```sh
cp .env.example .env  # if an example file is present; otherwise create .env yourself
# Add required credentials to .env, then:
docker compose up --build
```

The Compose stack starts Mosquitto and the application. The application image is built from this repository; it does not depend on a personal registry namespace. Do not check `.env` into version control.

## Configuration and health validation

Run the standalone configuration check from the repository root:

```sh
python -m tools.config_check
```

It checks the runtime version, required application directories, dependency declarations, and configuration syntax without contacting external services or displaying secret values. A non-zero exit code indicates a validation error. MQTT and LLM connectivity are deliberately not asserted because they depend on the deployment environment.

Primary environment settings include `MQTT_HOST`, `MQTT_PORT` (default 1883), and LLM credentials such as `GOOGLE_API_KEY`. Dashboard health is available at `GET /health` when the dashboard is running.

## Interfaces

- Dashboard: `http://localhost:5050`
- Driver view: `/driver/<shipment_id>`
- Analytics: `/analytics`
- SOP editor: `/sop-editor`
- Dashboard API: `/api/shipments`, `/api/alerts`, `/api/metrics`, `/api/stream`, `/api/hubs`, `/api/anomalies`, and `/api/rag-query`
- Pathway answer endpoint: `POST http://localhost:8765/v2/answer`

## Development checks

Run the configuration utility tests with:

```sh
python -m unittest discover -s tests -v
```

The sample data and simulator produce demonstration workloads; their displayed metrics are not production guarantees. Review broker access controls, credentials, and network exposure before deploying beyond a trusted development environment.

## Attribution

This repository contains adapted software. Retain the applicable upstream attribution and comply with the source project's licensing terms when redistributing. No license file is included here; consult the source distribution's license before reuse.
