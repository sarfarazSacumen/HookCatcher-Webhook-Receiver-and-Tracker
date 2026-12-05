# HookCatcher: Webhook Receiver and Tracker

Receives Git host webhooks, verifies them, stores them in SQLite and processes
them in a background worker with retries.

## Setup
    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    cp .env.example .env        # edit the secrets

## Run
    set -a; source .env; set +a
    uvicorn app.main:create_app --factory

Send a test event (second terminal, with venv and .env loaded):

    python scripts/send.py d-1        # succeeds
    python scripts/send.py d-2 2      # fails twice, then DONE
    python scripts/send.py d-3 99     # ends DEAD

API docs: http://127.0.0.1:8000/docs

## Test
    python -m pytest -v

## API
| Method | Path | Purpose |
|---|---|---|
| POST | /webhooks/{github,gitlab} | Receive (202, 401, 429) |
| GET | /events | Filters: status, provider, repository, event_type, limit, offset |
| GET | /events/{id} | Event with attempt history |
| POST | /events/{id}/replay | Re-queue a DEAD event |
| GET | /metrics | received, done, failed, dead |

## Design notes
- Signatures are checked on raw bytes with `hmac.compare_digest`.
- Dedup uses `UNIQUE(provider, delivery_id)`.
- "Exactly once in effect": duplicates are dropped; a crash mid-run causes a
  re-run, so handlers must be idempotent.
- Ordering: a repository's events run in arrival order. A DEAD event stops
  blocking, so a later replay runs out of the original order.
- `failed` in metrics means events currently waiting for a retry.
- Limitations: single worker process; rate limit is in memory; the `/events`
  and replay endpoints have no authentication.
