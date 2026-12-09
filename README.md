# Event-Driven Commerce

A microservices-based e-commerce platform built around event-driven architecture. Services communicate asynchronously over Kafka instead of calling each other directly: the order service publishes a fact about what happened, and the payment service reacts to it.

## Architecture

```
                    frontend (browser)
            │                              │
  POST/GET /orders              GET /payments/{order_id}
            ▼                              ▼
     order-service ──orders.events──▶ payment-service ──payments.events──▶ (future consumers)
            │                              │
            ▼                              ▼
    postgres (orders)              postgres (payments)
```

1. A client calls `POST /orders` on **order-service**. The order is written to Postgres, then an `OrderCreated` event is published to the `orders.events` Kafka topic.
2. **payment-service** consumes `orders.events`, "charges" the order through a simulated payment gateway, persists the result to its own Postgres table, and publishes either `PaymentSucceeded` or `PaymentFailed` to `payments.events`.
3. Processing is idempotent: each `order_id` can only have one payment row, so a redelivered/duplicate `OrderCreated` event is not charged twice.
4. The **frontend** doesn't sit in that pipeline — it's a plain browser client that calls `order-service`'s and `payment-service`'s HTTP APIs directly (`POST /orders`, `GET /orders`, `GET /payments/{order_id}`) and polls for the payment outcome, since there is no push channel out to a browser.

Each service owns its own database and schema — there is no shared database or synchronous service-to-service call.

## Services

### order-service (`services/order_service`)

- `POST /orders` — creates an order (`customer_id`, `total_amount`, `currency`) and publishes `OrderCreated` to `orders.events`.
- `GET /orders` — lists the 50 most recently created orders.
- `GET /orders/{order_id}` — fetches a single order (404 if unknown).
- `GET /health` — liveness check.
- Storage: `orders` and `order_items` tables (Postgres, via SQLAlchemy async + Alembic).

### payment-service (`services/payment_service`)

- Background Kafka consumer on `orders.events` (consumer group `payment-service`). For each `OrderCreated` event it calls a `SimulatedPaymentGateway`, which approves any amount up to `PAYMENT_FAILURE_THRESHOLD` (default `1000.0`) and declines anything above it.
- Persists the outcome to the `payments` table (one row per `order_id`) and publishes `PaymentSucceeded` or `PaymentFailed` to `payments.events`.
- `GET /payments/{order_id}` — fetches the payment row for an order (404 until payment-service has processed it).
- `GET /health` — reports `ok`/`degraded` based on whether the consumer loop is still running.

### frontend (`services/frontend`)

- A small React + Vite single-page app: a form to place an order, and a table of recent orders that polls `payment-service` every few seconds to show each order's payment outcome.
- Talks only to the two services' HTTP APIs (CORS-enabled for it on both) — it has no backend of its own and reads/writes no database directly.

### Event schemas

| Event | Published by | Topic | Key fields |
|---|---|---|---|
| `OrderCreated` | order-service | `orders.events` | `order_id`, `customer_id`, `total_amount`, `currency` |
| `PaymentSucceeded` | payment-service | `payments.events` | `payment_id`, `order_id`, `customer_id`, `amount`, `currency` |
| `PaymentFailed` | payment-service | `payments.events` | same as above, plus `reason` |

All events are JSON-encoded Pydantic models with `event_id`, `event_type`, and `occurred_at` on every message.

## Tech stack

- **FastAPI** + **Uvicorn** for the HTTP APIs
- **aiokafka** for producing/consuming events, against Kafka running in KRaft mode (`apache/kafka:4.0.0`, no Zookeeper)
- **SQLAlchemy 2.0 (async)** + **asyncpg** + **Alembic** for persistence and migrations
- **Pydantic v2** / **pydantic-settings** for request, event, and config validation
- **pytest** + **pytest-asyncio** for tests
- **React 18** + **Vite** for the frontend, plain `fetch` for HTTP (no state/data-fetching library)
- The root `requirements.txt` also pulls in `structlog`, `tenacity`, `httpx`, `redis`, and `confluent-kafka` for local tooling/experimentation; they aren't wired into either service yet — each service's own `requirements.txt` (used by its Dockerfile) only lists what it actually imports.

## Project structure

```
services/
  order_service/      # FastAPI app, Alembic migrations, Dockerfile, requirements.txt
    app/
      api/             # HTTP routes + request/response schemas
      domain/          # domain model (Order)
      events/          # event (Pydantic) schemas
      infrastructure/  # db session, ORM models, Kafka producer
      config.py        # pydantic-settings, reads the repo-root .env
      main.py          # FastAPI app + lifespan (topic bootstrap, producer lifecycle)
    tests/             # (empty so far)
  payment_service/    # FastAPI app (health + payment lookup) + background Kafka consumer
    app/
      api/             # GET /payments/{order_id} route + response schema
      consumers/       # OrderCreated handler + consumer loop
      events/          # event (Pydantic) schemas
      infrastructure/  # db session, ORM models, Kafka producer, simulated gateway
      config.py
      main.py
    tests/
      test_order_created_handler.py   # unit tests for the consumer handler
  frontend/            # React + Vite SPA (order form + polling order/payment list)
    src/
      api.js           # fetch wrappers around order-service / payment-service
      App.jsx           # form + orders table
      main.jsx
    Dockerfile           # node, runs the Vite dev server
shared/                # shared libraries/types across services (currently empty)
infrastructure/        # infra-as-code/deployment configs (currently empty)
tests/                 # cross-service/integration tests (currently empty)
docker-compose.yml     # postgres, kafka, kafka-ui, order-service, payment-service, frontend
Makefile               # up / down / build / test shortcuts
pyproject.toml         # pytest, black, isort, mypy config
requirements.txt       # root/dev dependency set (see note above)
```

## Getting started

1. Copy the environment template and adjust as needed:
   ```
   cp .env.example .env
   ```
2. Build and start everything:
   ```
   make build
   make up
   ```
   This starts Postgres, Kafka (KRaft, single broker), Kafka UI, order-service, payment-service, and the frontend. Each backend service runs `alembic upgrade head` before starting its API.
3. Default local ports (overridable via `.env`):
   - frontend: `http://localhost:5173` (`FRONTEND_PORT`)
   - order-service: `http://localhost:8000` (`ORDER_SERVICE_PORT`)
   - payment-service: `http://localhost:8001` (`PAYMENT_SERVICE_PORT`)
   - Kafka UI: `http://localhost:8080` (`KAFKA_UI_PORT`)
   - Postgres: `localhost:5432` (`POSTGRES_PORT`)
   - Kafka: `localhost:9092` (`KAFKA_PORT`)
4. Open `http://localhost:5173` and place an order through the form — the table below it polls payment-service and flips to `succeeded`/`failed` once the event is processed. Amounts over `PAYMENT_FAILURE_THRESHOLD` (default `1000.0`) are declined, so a large amount is the easy way to see a failure.

   Or drive it from the command line:
   ```
   curl -X POST http://localhost:8000/orders \
     -H "Content-Type: application/json" \
     -d '{"customer_id": "11111111-1111-1111-1111-111111111111", "total_amount": 49.99, "currency": "EUR"}'
   ```
   Then `curl http://localhost:8001/payments/<order_id>` once payment-service has had a moment to process it, or watch `payments.events` fill up in Kafka UI.
5. Tear down with `make down`.

Running the frontend outside Docker (hot reload): `cd services/frontend && npm install && npm run dev` — it defaults to `http://localhost:8000`/`:8001` for the two APIs, so this works against either the Dockerized backend or services run directly with `uvicorn`. Backend CORS is controlled by each service's `FRONTEND_ORIGINS` env var (comma-separated), defaulting to `http://localhost:5173`.

## Running tests

Each service ships its own `requirements.txt`; install a service's dependencies (plus `pytest`/`pytest-asyncio` from the root `requirements.txt`) into a virtualenv to run its tests, e.g.:

```
pip install -r services/payment_service/requirements.txt -r requirements.txt
pytest services/payment_service
```

`make test` is not wired up yet (it just prints a placeholder) — run `pytest` directly against the service you're working on. Only payment-service has tests so far, covering the `OrderCreated` handler (successful charge, declined charge, and idempotent redelivery).
