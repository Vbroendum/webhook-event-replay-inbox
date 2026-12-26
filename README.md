# Webhook & Event Replay Inbox

A self-hosted inbox that sits between a webhook sender and your backend. It
stores every request byte for byte in SQLite, answers `200` once it is on disk,
forwards it in the background, and lets you replay it later.

**Status:** early v0.1 skeleton. Ingest, delivery and replay work. The read API,
web UI and Docker image are not built yet.

## Run

```sh
go run .

# create a source
curl -X PUT localhost:8081/sources/github \
  -d '{"target_url":"http://localhost:3000/webhooks"}'

# receive an event, then replay it
curl localhost:8080/in/github -H 'Content-Type: application/json' -d '{"hello":"world"}'
curl -X POST localhost:8081/events/1/replay
```

| Variable      | Default          | Purpose                                      |
|---------------|------------------|----------------------------------------------|
| `INGEST_ADDR` | `127.0.0.1:8080` | Receives webhooks. The only port to expose.  |
| `ADMIN_ADDR`  | `127.0.0.1:8081` | Sources and replay. No authentication.       |
| `DB_PATH`     | `data/inbox.db`  | SQLite file. Contains full webhook payloads. |
| `RETRY_DELAYS`| `10s,1m,10m`     | Wait before each automatic retry. Empty disables retries. |

## API

| Port   | Endpoint                    | Response                    | Status  |
|--------|-----------------------------|-----------------------------|---------|
| ingest | `POST /in/{source_id}`      | `200 {event_id}`            | done    |
| admin  | `PUT /sources/{source_id}`  | `200` create or update      | done    |
| admin  | `POST /events/{id}/replay`  | `202 {event_id, attempt_id}`| done    |
| admin  | `GET /sources`              | list of sources             | planned |
| admin  | `GET /events?source_id=&before=&limit=` | newest first, with status, no bodies | planned |
| admin  | `GET /events/{id}`          | headers, body and attempts  | planned |
| admin  | `GET /events/{id}/body`     | raw bytes                   | planned |
| admin  | `GET /healthz`              | `200`                       | planned |
| admin  | `GET /`                     | web UI                      | planned |

## Behaviour to know about

- Delivery is at-least-once: a crash mid-delivery sends the event again.
- A failed delivery is retried 3 times, after 10 seconds, 1 minute and 10
  minutes. After that, replay it manually.
- Only failures that may pass are retried: no response, `5xx`, `408` and `429`.
  Other non-2xx responses, redirects included, fail at once.
- A manual replay is sent once, without retries, and replaces a waiting retry.
- Retries can arrive after newer events.
- Replay uses the source's current target URL.
- Stripe signatures include a timestamp, and Stripe's libraries reject those
  older than 5 minutes by default. Raise the tolerance in your development
  environment to replay older events.
