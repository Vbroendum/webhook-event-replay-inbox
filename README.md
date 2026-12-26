# Webhook & Event Replay Inbox

A self-hosted inbox that sits between a webhook sender and your backend. It
stores every request byte for byte in SQLite, answers `200` once it is on disk,
forwards it in the background, and lets you replay it later.

**Status:** early v0.1. Ingest, delivery, retries, replay and the web UI work.
There is no published image yet; build it from this repository.

## Run

```sh
docker compose up -d --build    # or, with Go installed: go run .
```

Open http://localhost:8081, then create a source and send it an event:

```sh

# create a source
curl -X PUT localhost:8081/sources/github \
  -d '{"target_url":"http://localhost:3000/webhooks"}'

# receive an event, then replay it
curl localhost:8080/in/github -H 'Content-Type: application/json' -d '{"hello":"world"}'
curl -X POST localhost:8081/events/1/replay
```

**In Docker, `localhost` in a target URL is the container itself.** To reach a
backend on your own machine, use `http://host.docker.internal:3000/webhooks`. On
Linux that backend must listen on `0.0.0.0`, not only on `127.0.0.1`.

Events are kept in the `inbox-data` volume. `docker compose down` keeps it;
`docker compose down -v` deletes it.

The Docker image listens on all container interfaces and stores its database in
`/data`. The defaults below are for running the binary directly.

| Variable      | Default          | Purpose                                      |
|---------------|------------------|----------------------------------------------|
| `INGEST_ADDR` | `127.0.0.1:8080` | Receives webhooks. The only port to expose.  |
| `ADMIN_ADDR`  | `127.0.0.1:8081` | Web UI and API. No authentication.           |
| `DB_PATH`     | `data/inbox.db`  | SQLite file. Contains full webhook payloads. |
| `RETRY_DELAYS`| `10s,1m,10m`     | Wait before each automatic retry. Empty disables retries. |

## API

| Port   | Endpoint                                | Response                              |
|--------|-----------------------------------------|---------------------------------------|
| ingest | `POST /in/{source_id}`                  | `200 {event_id}`                      |
| admin  | `GET /`                                 | web UI                                |
| admin  | `GET /sources`                          | `{sources}`                           |
| admin  | `PUT /sources/{source_id}`              | create or update                      |
| admin  | `GET /events?source_id=&before=&limit=` | `{events, has_more}`, newest first    |
| admin  | `GET /events/{id}`                      | headers, body text, delivery attempts |
| admin  | `GET /events/{id}/body`                 | exact bytes, as a download            |
| admin  | `POST /events/{id}/replay`              | `202 {event_id, attempt_id}`          |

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

## Demo

`demo/build.sh` builds a static version of the UI in `demo/dist`, with the
server simulated in the browser. It can be hosted anywhere and embedded in an
iframe. Don't put a real instance online as a demo: it has no login, and anyone
could make it send requests to any URL.

## License

[MIT](LICENSE)
