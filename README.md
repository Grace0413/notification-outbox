# Notification Outbox

A Flask API and PostgreSQL work queue for status notifications. If an order changes from *pending* to *ready*, a delayed *pending* update should never put it back in the queue. Replaying *ready* should also be safe, even if a worker stopped after the delivery provider accepted it.

This project makes those two failure modes reproducible with a local database, synthetic events and a simulated provider.

[Quick start](#quick-start) · [Replay results](#replay-results) · [Integration tests](test_service.py) · [Schema](schema.sql)

## How it works

```mermaid
flowchart LR
    C[Client] -->|POST /events| A[Flask API]
    A --> T
    subgraph T[PostgreSQL transaction]
        S[Lock stream and check version] --> Q[Record event and update queue]
    end
    Q -->|SKIP LOCKED| W[Workers]
    W -->|Event ID| P[Simulated provider]
    P -->|Separate commit| R[(Unique receipts)]
    W -->|Success or timeout| Q
    C -->|GET /events/id| A
```

The [service](service.py) treats each update as a complete snapshot. A stream identifies one recipient and topic. Three identifiers and constraints determine what happens next.

| Mechanism | What it protects |
| --- | --- |
| Unique event ID | Identical retries return the existing event. A changed payload under the same ID returns HTTP 409. |
| Unique stream and version pair | Two events cannot claim the same version. A newer version supersedes older queued jobs, including scheduled retries. |
| Unique provider receipt | A worker can retry after the provider commits but before the queue transaction commits. The simulated provider returns without creating another receipt. |

Workers lock the stream and job together using `FOR UPDATE SKIP LOCKED`. Other workers can claim unrelated jobs. On timeout, the worker schedules a retry after 1, 2 or 4 seconds. A fourth recorded timeout moves the job to `dead`. Tests inject the timeouts and advance the due time directly.

## Quick start

Tested on macOS with Apple Silicon, Python 3.12 and PostgreSQL 16.2. Run as a regular user. The demo starts a disposable database on a private Unix socket, two background workers and a local HTTP server. The database is removed on shutdown.

```sh
git clone https://github.com/Grace0413/notification-outbox.git
cd notification-outbox
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py
```

If the bundled PostgreSQL package is unavailable for your platform, install the other dependencies with `grep -v '^pgserver==' requirements.txt | python -m pip install -r /dev/stdin` and set `PG_BIN` to the directory containing your local `initdb`, `postgres` and `pg_ctl` binaries.

### Try a duplicate and a late update

In another terminal, submit the same snapshot twice, then submit the earlier version.

```sh
url=http://127.0.0.1:5055/events
for i in 1 2; do
  curl -sS "$url" -H 'Content-Type: application/json' \
    -d '{"event_id":"e2","stream_id":"order7","version":2,"message":"ready"}'
done
curl -sS "$url" -H 'Content-Type: application/json' \
  -d '{"event_id":"e1","stream_id":"order7","version":1,"message":"pending"}'
curl -sS "$url/e2"
curl -sS "$url/e1"
```

The first POST returns 202. The duplicate returns 200 and may show either `queued` or `sent` depending on worker timing. Once the queue drains, the two GET requests return these states.

```json
{"attempts":1,"event_id":"e2","state":"sent"}
```
```json
{"attempts":0,"event_id":"e1","state":"superseded"}
```

IDs use up to 80 ASCII letters, digits, underscores or hyphens. Versions are positive signed 64-bit integers. Messages must be nonblank and fit in 4,096 UTF-8 bytes. Request bodies are limited to 32 KiB.

## Replay results

Stop the demo with Ctrl+C and run the following in the activated environment. Each command starts its own temporary database.

```sh
python -m pytest -q
python replay.py
```

The [18 integration tests](test_service.py) cover concurrent submission, lock contention, recovery after provider acceptance, retries, stale snapshots, payload limits and asynchronous processing.

| Submissions | Duplicates | Superseded | Simulated receipts | Missing | Unexpected |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 500 | 400 | 100 | 0 | 0 |
| 10,000 | 5,000 | 4,000 | 1,000 | 0 | 0 |

[Replay code](replay.py) · [Recorded results](results.json) · [Test output](tests.txt)

Each stream has five versions, each submitted twice and shuffled with seed 42. Four producer threads call the enqueue function directly. After all writes finish, four workers drain the queue. The test compares the complete set of receipt IDs with the expected version 5 IDs. This checks correctness under batch replay. It does not measure live throughput or HTTP latency.

## Design limits

- **Snapshots** can replace earlier queued snapshots. Already sent messages cannot be recalled. A stream of incremental changes would require gap handling.
- **Delivery** can be attempted more than once. A real provider needs its own idempotency support or a way to reconcile ambiguous outcomes. A rolled-back attempt does not count toward the timeout limit.
- **Lock duration** includes the simulated send. A slow external provider would delay writes to the same stream. A production version could use expiring claims and reject completions from workers with stale claims.
- **Local use** keeps the demo small. The HTTP API has no authentication. Use only synthetic data on loopback.

## Development and license

Codex generated the implementation and integration tests for this standalone demonstration. The simulated provider never contacts an external messaging service.

[MIT License](LICENSE)
