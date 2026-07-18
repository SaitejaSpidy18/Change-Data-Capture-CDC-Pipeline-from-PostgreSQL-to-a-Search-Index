# PostgreSQL CDC to Meilisearch with Live SSE Dashboard

This project implements a real-time Change Data Capture (CDC) pipeline that streams committed row changes from PostgreSQL into Meilisearch and displays CDC activity in a live web UI using Server-Sent Events (SSE). It is designed to satisfy the assignment requirement of a single-command startup using Docker Compose, with automatic database initialization, seed data generation, logical replication, search indexing, LSN checkpointing, and a frontend containing the required `data-testid` attributes. [web:20][web:12][web:21]

## Overview

The system uses PostgreSQL as the source of truth, a custom CDC consumer that reads logical replication messages from the WAL using the `pgoutput` protocol, Meilisearch as the search sink, Redis as an event bridge, and a FastAPI service that exposes both search endpoints and a real-time SSE stream for the frontend. PostgreSQL logical replication is based on replication identity and publications, which makes it suitable for streaming row-level inserts, updates, and deletes to downstream systems without polling. [web:20][web:22]

### Goals

- Capture `INSERT`, `UPDATE`, and `DELETE` changes from PostgreSQL in near real time.
- Update the corresponding product document in Meilisearch within a few seconds.
- Persist the last processed Log Sequence Number (LSN) so the consumer can recover after restart.
- Expose `/api/cdc-stream` as an SSE endpoint with `text/event-stream`.
- Provide a simple frontend with:
  - `data-testid="search-input"`
  - `data-testid="search-results"`
  - `data-testid="cdc-feed"`
  - `data-testid="live-indicator"`

## Architecture

### Components

1. **PostgreSQL**
   - Stores the source tables: `categories`, `products`, and `inventory`
   - Runs with `wal_level=logical`
   - Creates the publication `my_publication`
   - Uses `REPLICA IDENTITY FULL` on `products` and `inventory`

2. **CDC Consumer**
   - Connects using PostgreSQL logical replication
   - Creates or reuses a logical replication slot
   - Parses `pgoutput` messages
   - Caches relation metadata from `Relation` messages
   - Applies product changes to Meilisearch
   - Publishes CDC metadata to Redis
   - Persists last processed LSN to disk

3. **Meilisearch**
   - Stores denormalized product documents for fast search
   - Supports searchable, filterable, and sortable attributes
   - Exposes a `/health` endpoint returning service availability, which is useful for readiness checks. [web:21]

4. **Redis**
   - Acts as a lightweight Pub/Sub bridge between the CDC consumer and the API

5. **API + Frontend**
   - Serves the HTML dashboard
   - Exposes `/api/search`
   - Exposes `/api/categories`
   - Exposes `/api/cdc-stream` as a real-time SSE endpoint

### Data Flow

1. A row is inserted, updated, or deleted in PostgreSQL.
2. PostgreSQL writes the change to the WAL.
3. The CDC consumer reads the logical replication stream from the replication slot.
4. The CDC consumer parses `pgoutput` messages and determines the affected table and row.
5. The consumer rebuilds or removes the corresponding document in Meilisearch.
6. The consumer publishes a small CDC event to Redis.
7. The API subscribes and forwards those events to connected browsers via SSE.
8. The consumer writes the last processed transaction LSN to a checkpoint file.

## Why logical replication

Logical replication allows replication of database objects and their changes based on row identity rather than physical block copies, which makes it appropriate for streaming business-level data changes into a search engine or another service. PostgreSQL implements logical replication using publications and subscribers, and replication identity determines how changed rows are identified for updates and deletes. [web:20][web:22]

## Repository Structure

```text
.
├── docker-compose.yml
├── .env.example
├── submission.json
├── README.md
├── init-db/
│   └── init.sql
├── cdc-consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py
└── api/
    ├── Dockerfile
    ├── requirements.txt
    ├── main.py
    └── static/
        └── index.html
```

## Services

### `postgres`
Runs PostgreSQL 14 with `wal_level=logical`, `max_replication_slots`, and `max_wal_senders` configured so logical replication can work correctly. The official Postgres image supports startup initialization scripts placed in `/docker-entrypoint-initdb.d`, which is how the schema and publication are created automatically. [web:20][web:12]

### `meilisearch`
Runs the search index. The health check uses the official `/health` endpoint and waits until the instance reports as available. [web:21]

### `redis`
Provides Pub/Sub messaging for CDC event metadata.

### `cdc-consumer`
Custom Python service that:
- Waits for dependencies to become healthy
- Seeds the database if the product count is below the required threshold
- Configures Meilisearch index settings
- Creates the logical replication slot if it does not exist
- Starts consuming logical replication messages
- Writes LSN checkpoints to disk

### `api`
FastAPI application that:
- Serves the frontend
- Proxies search requests to Meilisearch
- Exposes `/api/cdc-stream` for live CDC events

## Environment Variables

Copy `.env.example` to `.env` before startup.

### Required variables

| Variable | Purpose |
|---|---|
| `POSTGRES_USER` | PostgreSQL username |
| `POSTGRES_PASSWORD` | PostgreSQL password |
| `POSTGRES_DB` | PostgreSQL database name |
| `POSTGRES_PORT` | Host port for PostgreSQL |
| `MEILI_HTTP_ADDR` | Internal Meilisearch URL |
| `MEILI_MASTER_KEY` | Meilisearch admin/master key |
| `MEILI_PORT` | Host port for Meilisearch |
| `REDIS_PORT` | Host port for Redis |
| `API_PORT` | Host port for API/frontend |
| `CDC_PUBLICATION_NAME` | Publication used by logical replication |
| `CDC_REPLICATION_SLOT` | Logical replication slot name |
| `CDC_CHECKPOINT_FILE` | File path for LSN persistence |
| `SEED_PRODUCT_COUNT` | Number of products to seed |

### Example

```env
POSTGRES_USER=appuser
POSTGRES_PASSWORD=apppassword
POSTGRES_DB=appdb
POSTGRES_PORT=5432

MEILI_HTTP_ADDR=http://meilisearch:7700
MEILI_MASTER_KEY=masterKey123
MEILI_PORT=7700

REDIS_PORT=6379
API_PORT=8000

CDC_PUBLICATION_NAME=my_publication
CDC_REPLICATION_SLOT=my_replication_slot
CDC_CHECKPOINT_FILE=/app/data/lsn_checkpoint.txt
SEED_PRODUCT_COUNT=10000
```

## Startup

Docker Compose can control startup order and can wait for dependencies to become healthy when using the long-form `depends_on` syntax together with service health checks. This is important because database and search services often need extra time before they are actually ready to accept connections. [web:12]

### Start everything

```bash
cp .env.example .env
docker compose up --build -d
```

### Check status

```bash
docker compose ps
```

Wait until all services report healthy. Meilisearch readiness is verified using `/health`, and the Compose health-check plus `service_healthy` dependency pattern is the supported way to block dependent startup on real readiness instead of just container start. [web:21][web:12]

### Follow logs

```bash
docker compose logs -f postgres
docker compose logs -f cdc-consumer
docker compose logs -f api
```

## Database Initialization

The Postgres container automatically executes `init-db/init.sql` during first-time initialization. That script creates:

- `categories`
- `products`
- `inventory`
- publication `my_publication`

It also configures:

- `ALTER TABLE products REPLICA IDENTITY FULL;`
- `ALTER TABLE inventory REPLICA IDENTITY FULL;`

This is necessary because logical replication uses replication identity to identify changed rows, especially for updates and deletes. [web:20]

## Data Seeding

The CDC consumer seeds the database on first startup if `products` contains fewer than 5000 rows. By default, it creates about 10000 product records using generated category, product, description, price, and inventory values.

This ensures the assignment’s minimum seeded row requirement is satisfied automatically after a single `docker compose up` run.

## Search Document Model

Each product is indexed into Meilisearch as a flattened document:

```json
{
  "id": 101,
  "name": "Wireless Headphones",
  "description": "Noise-cancelling over-ear headphones",
  "price": 299.99,
  "category": "Electronics",
  "quantity": 50,
  "in_stock": true
}
```

### Search index settings

The project configures these fields in Meilisearch:

- Searchable: `name`, `description`, `category`
- Filterable: `category`, `in_stock`
- Sortable: `price`, `quantity`

## CDC Consumer Details

### Responsibilities

The consumer performs the following sequence:

1. Wait for PostgreSQL and Meilisearch to become ready
2. Seed the database if needed
3. Create the Meilisearch index and settings
4. Ensure the logical replication slot exists
5. Read the saved LSN checkpoint, if present
6. Start logical replication from the checkpointed LSN or `0/0`
7. Parse replication messages from `pgoutput`
8. Apply changes to Meilisearch
9. Publish CDC event metadata to Redis
10. Save the commit LSN after successful processing

### Parsed message types

The consumer is designed around the logical replication stream and handles the important low-level message categories:

- `Begin`
- `Relation`
- `Insert`
- `Update`
- `Delete`
- `Commit`

`Relation` messages are cached so later row-level messages can be mapped from numeric `relation_id` values to actual table names and column layouts. PostgreSQL logical replication architecture relies on this form of message-based decoding and row identity rather than direct table polling. [web:22][web:20]

### At-least-once delivery

The consumer writes the last successfully processed commit LSN to a checkpoint file after indexing work completes. If the service crashes after writing to Meilisearch but before saving the LSN, the same change may be processed again after restart, which is acceptable because the sink operation is idempotent for upserts by document ID. This is the intended at-least-once delivery behavior for this project.

### Checkpoint file

```text
/app/data/lsn_checkpoint.txt
```

## API Endpoints

### `GET /health`
Returns a simple health payload.

### `GET /`
Serves the frontend dashboard.

### `GET /api/search`
Searches products through Meilisearch.

#### Query params
- `q` — full-text query
- `category` — optional category filter
- `in_stock` — optional stock filter

### `GET /api/categories`
Returns available categories extracted from the search index.

### `GET /api/cdc-stream`
Streams CDC metadata using Server-Sent Events.

#### Example event

```text
event: cdc_event
data: {"table":"products","operation":"UPDATE","timestamp":"2026-07-18T05:30:00+00:00"}
```

## Frontend

The frontend is intentionally simple and test-friendly. It includes:

- Search input with debouncing
- Category filter
- Stock filter
- Search results panel
- Live CDC feed
- Live indicator that flashes on new events

### Required DOM hooks

The assignment requires these exact test IDs, and the frontend provides them:

```html
<input data-testid="search-input" ... />
<div data-testid="search-results" ...></div>
<div data-testid="cdc-feed" ...></div>
<div data-testid="live-indicator" ...></div>
```

## Verification Guide

This section maps directly to the assignment checks.

### 1. Verify all services are healthy

```bash
docker compose ps
```

All services should reach healthy state within a few minutes when health checks and startup ordering are configured correctly. Compose supports dependency startup ordering with `condition: service_healthy`, but the dependency must define a real healthcheck for the condition to work as intended. [web:12]

### 2. Verify schema and seed data

```bash
docker compose exec postgres psql -U appuser -d appdb -c "\dt"
docker compose exec postgres psql -U appuser -d appdb -c "SELECT count(*) FROM products;"
docker compose exec postgres psql -U appuser -d appdb -c "SELECT pubname FROM pg_publication;"
docker compose exec postgres psql -U appuser -d appdb -c "SELECT relname, relreplident FROM pg_class WHERE relname IN ('products','inventory');"
```

Expected:
- Tables `products`, `categories`, and `inventory` exist
- `products` count is at least 5000
- Publication exists
- `relreplident = 'f'` for `products` and `inventory`

Logical replication depends on replication identity for change propagation semantics, especially update and delete handling. [web:20]

### 3. Verify insert propagation

```bash
docker compose exec postgres psql -U appuser -d appdb -c "INSERT INTO products(name, description, price, category_id) VALUES ('Unique CDC Product 001', 'CDC insert verification', 123.45, 1);"
sleep 5
curl -X POST "http://localhost:7700/indexes/products/search" \
  -H "Authorization: Bearer masterKey123" \
  -H "Content-Type: application/json" \
  --data '{"q":"Unique CDC Product 001"}'
```

Expected:
- Search result contains the inserted product document

### 4. Verify update propagation

```bash
docker compose exec postgres psql -U appuser -d appdb -c "UPDATE products SET price = 777.77 WHERE name = 'Unique CDC Product 001';"
sleep 5
curl -X POST "http://localhost:7700/indexes/products/search" \
  -H "Authorization: Bearer masterKey123" \
  -H "Content-Type: application/json" \
  --data '{"q":"Unique CDC Product 001"}'
```

Expected:
- Document appears with updated price

### 5. Verify delete propagation

```bash
docker compose exec postgres psql -U appuser -d appdb -c "DELETE FROM products WHERE name = 'Unique CDC Product 001';"
sleep 5
curl -X POST "http://localhost:7700/indexes/products/search" \
  -H "Authorization: Bearer masterKey123" \
  -H "Content-Type: application/json" \
  --data '{"q":"Unique CDC Product 001"}'
```

Expected:
- Search returns no matching document

### 6. Verify LSN recovery

```bash
docker compose stop cdc-consumer
docker compose exec postgres psql -U appuser -d appdb -c "INSERT INTO products(name, description, price, category_id) VALUES ('LSN Recovery Product 001', 'Inserted while consumer stopped', 222.22, 1);"
docker compose start cdc-consumer
sleep 8
curl -X POST "http://localhost:7700/indexes/products/search" \
  -H "Authorization: Bearer masterKey123" \
  -H "Content-Type: application/json" \
  --data '{"q":"LSN Recovery Product 001"}'
```

Expected:
- Product appears after consumer restart

### 7. Verify SSE stream

Terminal 1:

```bash
curl -N http://localhost:8000/api/cdc-stream
```

Terminal 2:

```bash
docker compose exec postgres psql -U appuser -d appdb -c "INSERT INTO products(name, description, price, category_id) VALUES ('SSE Test Product 001', 'SSE verification', 333.33, 1);"
```

Expected:
- SSE client receives an event in the required JSON structure

### 8. Verify frontend test IDs

Open:

```text
http://localhost:8000
```

Check that the DOM contains:
- `search-input`
- `search-results`
- `cdc-feed`
- `live-indicator`

### 9. Verify `.env.example`

Ensure the root file exists and contains placeholder values, not production secrets.

### 10. Verify `submission.json`

Ensure the root file exists and follows:

```json
{
  "apiBaseUrl": "http://localhost:8000",
  "searchIndexUrl": "http://localhost:7700",
  "searchIndexApiKey": "masterKey123"
}
```

## PowerShell Commands

These commands are useful if working from VS Code on Windows PowerShell.

### Start stack

```powershell
Copy-Item .env.example .env -Force
docker compose up --build -d
docker compose ps
```

### Check seeded count

```powershell
docker compose exec postgres psql -U appuser -d appdb -c "SELECT count(*) FROM products;"
```

### Insert a product

```powershell
docker compose exec postgres psql -U appuser -d appdb -c "INSERT INTO products(name, description, price, category_id) VALUES ('PowerShell Test Product 001', 'Inserted from PowerShell', 444.44, 1);"
```

### Search by name

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:7700/indexes/products/search `
  -Headers @{Authorization='Bearer masterKey123';'Content-Type'='application/json'} `
  -Body '{"q":"PowerShell Test Product 001"}'
```

### Tail logs

```powershell
docker compose logs -f cdc-consumer
docker compose logs -f api
```

## Health Checks and Readiness

This project uses Docker Compose health checks and long-form dependency conditions to ensure dependent services do not start too early. Compose documentation explicitly supports dependency ordering and readiness via `depends_on` with `condition: service_healthy`, which is more reliable than using simple startup ordering alone. [web:12]

### Health check summary

- **Postgres**: `pg_isready`
- **Meilisearch**: `/health`
- **Redis**: `redis-cli ping`
- **CDC Consumer**: heartbeat file existence
- **API**: `/health`

## Common Pitfalls

### Consumer starts before dependencies are ready
Use long-form `depends_on` with `condition: service_healthy` and define real health checks on dependencies. Simple short-form dependency ordering does not guarantee readiness. [web:12]

### Meilisearch health check never passes
Verify the Meilisearch container is reachable internally and that `/health` returns available, since that is the documented health endpoint behavior. [web:21]

### No CDC events arrive
Check:
- `wal_level=logical`
- publication exists
- replication slot exists
- `REPLICA IDENTITY FULL` is configured where needed
- consumer logs show `Relation`, `Insert`, `Update`, `Delete`, and `Commit` processing

### Product inserts do not appear in search
Check:
- CDC consumer logs
- Meilisearch index settings
- API search endpoint
- whether the inserted row has a valid `category_id`

### Recovery after restart does not work
Check:
- checkpoint file exists
- consumer reads the stored LSN
- the replication slot still exists
- the stopped interval included a real committed write

## Design Decisions

### Why Meilisearch
Meilisearch is easy to run in Docker, has a clear health endpoint, and supports flexible text search, filtering, and sorting with relatively low setup overhead. [web:21]

### Why Redis
Redis Pub/Sub is a simple bridge for real-time event metadata and avoids tightly coupling the CDC process to the API process.

### Why FastAPI
FastAPI provides lightweight HTTP APIs and works well for SSE-based real-time endpoints.

### Why LSN checkpoint files
A file-based checkpoint is simple, explicit, and enough to demonstrate at-least-once delivery behavior in a project submission.

## Security Notes

- Do not commit real secrets.
- `.env.example` should contain placeholder values only.
- Replace default keys and passwords if deploying outside local development.

## Submission Notes

The evaluator is expected to clone the repository and run:

```bash
docker compose up
```

After startup:
- schema must exist
- data must be seeded
- CDC consumer must run
- search must work
- SSE stream must work
- frontend must contain the required `data-testid` hooks

This repository is structured to meet those requirements with a single Compose-based startup workflow. Docker Compose startup ordering and health checks provide the foundation for dependable service initialization, while PostgreSQL logical replication supplies the low-level CDC stream used by the custom consumer. 