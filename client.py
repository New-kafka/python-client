"""Client library for the QMS queue service (Zookeeper public API).

Defaults come from the environment when not passed explicitly:
    QMS_URL      base URL, default http://localhost:8000
    QMS_API_KEY  sent as the X-API-Key header when set

Error semantics:
    - push / push_batch / pull raise QueueError on HTTP 4xx/5xx and on network errors.
    - push / push_batch: 5xx, read timeouts and connection errors are retried with
      exponential backoff (``retries`` times). A retry can duplicate a message the server
      already stored, so delivery is at-least-once.
    - pull: retried only on connection errors (request never sent). A 5xx or read timeout
      is raised without retry, because the server may already have removed a message.
    - 4xx is never retried.
    - pull() returns None when the queue is empty (HTTP 204).
"""

from __future__ import annotations

import base64
import json
import logging
import os
import threading
from typing import Callable, Iterable, List, Optional, Tuple, Union

import requests

log = logging.getLogger(__name__)

DEFAULT_URL = "http://localhost:8000"
DEFAULT_TIMEOUT = 5.0
DEFAULT_RETRIES = 3
DEFAULT_BACKOFF = 0.2  # seconds, doubled after each failed attempt

Payload = Union[bytes, str]
Message = Tuple[str, bytes]


class QueueError(Exception):
    """HTTP error response or network failure. ``status_code`` is None for network errors."""

    def __init__(self, message: str, status_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


def _to_bytes(value: object) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    raise TypeError(f"value must be bytes or str, not {type(value).__name__}")


def _encode(value: object) -> str:
    return base64.b64encode(_to_bytes(value)).decode("ascii")


def _error_text(resp: requests.Response, path: str) -> str:
    try:
        body = resp.json()
        if isinstance(body, dict) and "error" in body:
            return f"{path}: HTTP {resp.status_code}: {body['error']}"
    except ValueError:
        pass
    return f"{path}: HTTP {resp.status_code}: {resp.text.strip()[:200]}"


def _json(resp: requests.Response, path: str) -> dict:
    try:
        body = resp.json()
    except ValueError as exc:
        raise QueueError(f"{path}: invalid JSON response: {exc}", resp.status_code) from exc
    if not isinstance(body, dict):
        raise QueueError(f"{path}: unexpected response body", resp.status_code)
    return body


class QueueClient:
    def __init__(
        self,
        url: Optional[str] = None,
        api_key: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        retries: int = DEFAULT_RETRIES,
        backoff: float = DEFAULT_BACKOFF,
        session: Optional[requests.Session] = None,
    ):
        self.url = (url or os.environ.get("QMS_URL") or DEFAULT_URL).rstrip("/")
        if api_key is None:
            api_key = os.environ.get("QMS_API_KEY") or None
        self.api_key = api_key
        self.timeout = timeout
        self.retries = retries
        self.backoff = backoff
        self._session = session or requests.Session()
        self._stop_event = threading.Event()
        self._threads: List[threading.Thread] = []

    # ----- lifecycle -------------------------------------------------------

    def __enter__(self) -> "QueueClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        """Stop subscribers and close the HTTP session."""
        self.stop()
        self._session.close()

    # ----- HTTP ------------------------------------------------------------

    def _headers(self) -> dict:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        return headers

    def _post(self, path: str, payload: Optional[dict] = None, *, destructive: bool = False) -> requests.Response:
        """POST with retries. Returns a 2xx/204 response or raises QueueError.

        ``destructive`` marks requests whose server side effect is not idempotent (pop).
        For those, a 5xx or read timeout may mean the server already acted, so they are
        never retried. Only connection-level failures (nothing reached the server) retry.
        """
        url = self.url + path
        last_error: Optional[QueueError] = None
        for attempt in range(self.retries + 1):
            if attempt:
                self._stop_event.wait(self.backoff * (2 ** (attempt - 1)))
            try:
                resp = self._session.request(
                    "POST", url, json=payload, headers=self._headers(), timeout=self.timeout
                )
            except requests.ConnectionError as exc:
                # Connect failure: the request never reached the server, safe to retry.
                last_error = QueueError(f"{path}: network error: {exc}")
                continue
            except requests.RequestException as exc:
                # Read timeout or other mid-request failure: the server may have acted.
                if destructive:
                    raise QueueError(f"{path}: network error (not retried, request may have been applied): {exc}") from exc
                last_error = QueueError(f"{path}: network error: {exc}")
                continue
            if resp.status_code >= 500:
                if destructive:
                    raise QueueError(
                        f"{path}: HTTP {resp.status_code} (not retried, request may have been applied)",
                        resp.status_code,
                    )
                last_error = QueueError(_error_text(resp, path), resp.status_code)
                continue
            if resp.status_code >= 400:
                raise QueueError(_error_text(resp, path), resp.status_code)
            return resp
        assert last_error is not None
        raise last_error

    # ----- public API ------------------------------------------------------

    def push(self, key: str, value: Payload) -> None:
        """Append one message. ``value`` is bytes, or str (UTF-8 encoded)."""
        if not isinstance(key, str):
            raise TypeError(f"key must be str, not {type(key).__name__}")
        self._post("/push", {"key": key, "value": _encode(value)})

    def push_batch(self, key: str, values: Iterable[Payload]) -> int:
        """Append many messages in one request. Returns the count the server stored."""
        if not isinstance(key, str):
            raise TypeError(f"key must be str, not {type(key).__name__}")
        encoded = [_encode(v) for v in values]
        resp = self._post("/push_batch", {"key": key, "values": encoded})
        return int(_json(resp, "/push_batch").get("count", len(encoded)))

    def pull(self) -> Optional[Message]:
        """Pop one message. Returns (key, value) or None when the queue is empty."""
        resp = self._post("/pop", destructive=True)
        if resp.status_code == 204:
            return None
        body = _json(resp, "/pop")
        try:
            value = base64.b64decode(body["value"], validate=True)
            return str(body["key"]), value
        except (KeyError, TypeError, ValueError) as exc:
            raise QueueError(f"/pop: malformed response: {exc}", resp.status_code) from exc

    def subscribe(
        self, callback: Callable[[str, bytes], None], poll_interval: float = 0.1
    ) -> threading.Thread:
        """Start a daemon thread that pops messages and calls ``callback(key, value)``.

        Pops are destructive: a message is removed before the callback runs, so if the
        callback raises, the message is logged and dropped (it is not redelivered).
        Stop with ``stop()`` or ``close()``.
        """
        thread = threading.Thread(
            target=self._poll_loop,
            args=(callback, poll_interval),
            name="qms-subscriber",
            daemon=True,
        )
        self._threads.append(thread)
        thread.start()
        return thread

    def stop(self, timeout: float = 5.0) -> None:
        """Signal all subscriber threads to exit and wait for them (up to ``timeout`` each)."""
        self._stop_event.set()
        current = threading.current_thread()
        for thread in self._threads:
            if thread is not current:
                thread.join(timeout)
        self._threads.clear()

    def _poll_loop(self, callback: Callable[[str, bytes], None], poll_interval: float) -> None:
        while not self._stop_event.is_set():
            try:
                message = self.pull()
            except QueueError as exc:
                log.warning("pull failed, retrying in %.2fs: %s", poll_interval, exc)
                self._stop_event.wait(poll_interval)
                continue
            if message is None:
                self._stop_event.wait(poll_interval)
                continue
            key, value = message
            try:
                callback(key, value)
            except Exception:
                log.exception("subscriber callback failed for key %r; message dropped", key)
