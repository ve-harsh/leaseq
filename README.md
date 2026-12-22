# leaseq

A durable job queue over HTTP, backed by PostgreSQL.

| Endpoint | Purpose |
|---|---|
| `POST /jobs` | enqueue `{queue, payload, max_attempts?, idempotency_key?}` |
| `POST /jobs/claim` | lease work `{queue, limit?, lease_secs?}` |
| `POST /jobs/{id}/complete`, `/fail`, `/heartbeat` | requires `{lease_token}` |
| `POST /jobs/{id}/requeue` | revive a dead job |
| `GET /jobs/{id}`, `GET /stats` | inspect |

## Design

- Claims use `FOR UPDATE SKIP LOCKED`, so workers do not block each other.
- Each claim issues a new lease token; a stale worker gets `409` (fencing).
- Delivery is **at-least-once**: a crashed worker's job is re-leased, so handlers must be idempotent.
- Failures retry with exponential backoff, then dead-letter.

## Limitations

No authentication; polling only (no `LISTEN/NOTIFY`); expired final attempts are buried on the next claim.

## Run

```sh
docker compose up -d
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
cargo run      # migrations run on start; listens on 127.0.0.1:3000
cargo test     # each test gets a fresh database
```

Stack: Rust, Axum, SQLx, PostgreSQL, Tokio.
