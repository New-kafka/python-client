# qms-client (Python)

Small client for the QMS queue service. Dependency: `requests`.

```bash
pip install -e .        # or copy client.py into your project
```

The module is `client`, so after install: `from client import QueueClient`.

## Configuration

| Setting | Env var | Default |
|---|---|---|
| URL | `QMS_URL` | `http://localhost:8000` |
| API key (sent as `X-API-Key`) | `QMS_API_KEY` | none |

Constructor: `QueueClient(url=None, api_key=None, timeout=5.0, retries=3, backoff=0.2, session=None)`.
Explicit arguments win over env vars.

## Usage

```python
from client import QueueClient, QueueError

with QueueClient() as q:                      # close() on exit
    q.push("orders", b"raw bytes")            # bytes, or str (UTF-8)
    q.push_batch("orders", [b"a", "b"])       # returns stored count

    msg = q.pull()                            # (key, bytes) or None when empty
    if msg is not None:
        key, value = msg

    def handle(key: str, value: bytes) -> None:
        print(key, value)

    q.subscribe(handle, poll_interval=0.1)    # daemon thread
    q.stop()                                  # or close(); waits for the thread
```

## API

| Method | Returns | Raises |
|---|---|---|
| `push(key, value)` | `None` | `TypeError` (value not bytes/str, key not str), `QueueError` |
| `push_batch(key, values)` | `int` (count) | `TypeError`, `QueueError` |
| `pull()` | `(key: str, value: bytes)` or `None` if queue empty (HTTP 204) | `QueueError` |
| `subscribe(callback, poll_interval=0.1)` | `threading.Thread` (daemon) | - |
| `stop(timeout=5.0)` / `close()` | `None` | - |

## Error semantics

- Any HTTP 4xx/5xx after retries, and any network/timeout error, raises `QueueError`.
  - `.status_code` is the HTTP status, or `None` for network errors.
  - The message includes the server's `error` field when present.
- 5xx and connection errors are retried up to `retries` times (default 3) with exponential backoff.
- 4xx is never retried.
- `pull()` never returns a string or a tuple of mixed types: it is `None` or `(key, bytes)`.

**Retries are at-least-once, not exactly-once.** If a `push` reaches the server but the response is lost, the retry can store the message twice. If a `pop` succeeds on the server but the response is lost, that message is gone. Pop is destructive, so there is no redelivery.

## Subscribers

`subscribe(callback)` pops in a loop on a daemon thread. A message is removed before the callback runs. If the callback raises, the exception is logged with `logging` and the loop continues, but that message is not redelivered.

## Tests and examples

```bash
python -m unittest discover -s tests -v   # unit tests, mocked, no server needed
QMS_URL=http://localhost:8000 python examples/demo.py   # live server
```
