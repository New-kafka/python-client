"""Unit tests for client.py. No network: the requests.Session is mocked.

Run from python-client/:  python -m unittest discover -s tests -v
"""

import base64
import itertools
import json
import sys
import threading
import unittest
from pathlib import Path
from unittest import mock

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from client import QueueClient, QueueError  # noqa: E402


class FakeResponse:
    def __init__(self, status_code, body=None, text=None):
        self.status_code = status_code
        self._body = body
        if text is not None:
            self.text = text
        elif body is not None:
            self.text = json.dumps(body)
        else:
            self.text = ""

    def json(self):
        if self._body is None:
            raise ValueError("no JSON body")
        return self._body


def make_client(responses, **kwargs):
    session = mock.Mock(spec=requests.Session)
    if isinstance(responses, list):
        # After the scripted responses, keep answering "queue empty" so background
        # subscribers never hit an exhausted mock while a test is shutting down.
        session.request.side_effect = itertools.chain(responses, itertools.repeat(FakeResponse(204)))
    else:
        session.request.return_value = responses
    kwargs.setdefault("backoff", 0)
    return QueueClient(url="http://qms.test", session=session, **kwargs), session


class ConfigTests(unittest.TestCase):
    def test_defaults_from_env(self):
        with mock.patch.dict("os.environ", {"QMS_URL": "http://env.test/", "QMS_API_KEY": "secret"}):
            c = QueueClient(session=mock.Mock())
        self.assertEqual(c.url, "http://env.test")
        self.assertEqual(c.api_key, "secret")
        self.assertEqual(c.timeout, 5.0)

    def test_explicit_args_override_env(self):
        with mock.patch.dict("os.environ", {"QMS_URL": "http://env.test", "QMS_API_KEY": "envkey"}):
            c = QueueClient(url="http://arg.test", api_key="argkey", session=mock.Mock())
        self.assertEqual(c.url, "http://arg.test")
        self.assertEqual(c.api_key, "argkey")

    def test_default_url_when_nothing_set(self):
        with mock.patch.dict("os.environ", {}, clear=True):
            c = QueueClient(session=mock.Mock())
        self.assertEqual(c.url, "http://localhost:8000")
        self.assertIsNone(c.api_key)


class PushTests(unittest.TestCase):
    def test_push_bytes_sends_base64_without_json_encoding_value(self):
        c, session = make_client(FakeResponse(200, {"message": "ok"}))
        c.push("k1", b"\x00\xffraw")
        args, kwargs = session.request.call_args
        self.assertEqual(args, ("POST", "http://qms.test/push"))
        self.assertEqual(kwargs["json"], {"key": "k1", "value": base64.b64encode(b"\x00\xffraw").decode()})

    def test_push_str_is_utf8_encoded(self):
        c, session = make_client(FakeResponse(200, {"message": "ok"}))
        c.push("k1", "héllo")
        sent = session.request.call_args.kwargs["json"]["value"]
        self.assertEqual(base64.b64decode(sent), "héllo".encode("utf-8"))

    def test_push_rejects_other_types(self):
        c, session = make_client(FakeResponse(200, {"message": "ok"}))
        with self.assertRaises(TypeError):
            c.push("k1", 42)
        with self.assertRaises(TypeError):
            c.push("k1", {"a": 1})
        session.request.assert_not_called()

    def test_push_rejects_non_str_key(self):
        c, _ = make_client(FakeResponse(200, {"message": "ok"}))
        with self.assertRaises(TypeError):
            c.push(1, b"x")

    def test_push_batch_returns_count(self):
        c, session = make_client(FakeResponse(200, {"message": "ok", "count": 2}))
        self.assertEqual(c.push_batch("k", [b"a", "b"]), 2)
        sent = session.request.call_args.kwargs["json"]
        self.assertEqual(sent["key"], "k")
        self.assertEqual([base64.b64decode(v) for v in sent["values"]], [b"a", b"b"])

    def test_push_http_error_raises_with_server_message(self):
        c, _ = make_client(FakeResponse(400, {"error": "bad key"}))
        with self.assertRaises(QueueError) as ctx:
            c.push("k", b"x")
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertIn("bad key", str(ctx.exception))


class PullTests(unittest.TestCase):
    def test_pull_returns_key_and_bytes(self):
        payload = base64.b64encode(b"\x01\x02").decode()
        c, session = make_client(FakeResponse(200, {"message": "ok", "key": "k1", "value": payload}))
        self.assertEqual(c.pull(), ("k1", b"\x01\x02"))
        self.assertEqual(session.request.call_args.args, ("POST", "http://qms.test/pop"))

    def test_pull_empty_queue_returns_none(self):
        c, _ = make_client(FakeResponse(204))
        self.assertIsNone(c.pull())

    def test_pull_malformed_body_raises(self):
        c, _ = make_client(FakeResponse(200, {"message": "ok", "key": "k"}))
        with self.assertRaises(QueueError):
            c.pull()

    def test_pull_non_json_body_raises(self):
        c, _ = make_client(FakeResponse(200, text="<html>"))
        with self.assertRaises(QueueError):
            c.pull()

    def test_pull_bad_base64_raises(self):
        c, _ = make_client(FakeResponse(200, {"message": "ok", "key": "k", "value": "!!!not-b64"}))
        with self.assertRaises(QueueError):
            c.pull()


class ErrorAndRetryTests(unittest.TestCase):
    def test_push_5xx_is_retried_then_succeeds(self):
        ok = FakeResponse(200, {"message": "ok"})
        c, session = make_client([FakeResponse(503, text="down"), FakeResponse(500, text="x"), ok], retries=3)
        c.push("k", b"x")
        self.assertEqual(session.request.call_count, 3)

    def test_pull_5xx_is_not_retried(self):
        # Pop is destructive: a 5xx may mean the server already removed a message.
        c, session = make_client([FakeResponse(503, text="down"), FakeResponse(204)], retries=3)
        with self.assertRaises(QueueError):
            c.pull()
        self.assertEqual(session.request.call_count, 1)

    def test_pull_read_timeout_is_not_retried(self):
        session = mock.Mock()
        session.request.side_effect = [requests.exceptions.ReadTimeout("slow"), FakeResponse(204)]
        c = QueueClient(url="http://qms.test", retries=3, backoff=0, session=session)
        with self.assertRaises(QueueError):
            c.pull()
        self.assertEqual(session.request.call_count, 1)

    def test_pull_connect_error_is_retried(self):
        # Connect failure: the request never reached the server, so retrying is safe.
        session = mock.Mock()
        session.request.side_effect = [requests.exceptions.ConnectionError("refused"), FakeResponse(204)]
        c = QueueClient(url="http://qms.test", retries=3, backoff=0, session=session)
        self.assertIsNone(c.pull())
        self.assertEqual(session.request.call_count, 2)

    def test_5xx_exhausts_retries(self):
        c, session = make_client(FakeResponse(503, {"error": "no brokers"}), retries=3)
        with self.assertRaises(QueueError) as ctx:
            c.push("k", b"x")
        self.assertEqual(ctx.exception.status_code, 503)
        self.assertEqual(session.request.call_count, 4)  # 1 attempt + 3 retries

    def test_zero_retries_means_single_attempt(self):
        c, session = make_client(FakeResponse(503), retries=0)
        with self.assertRaises(QueueError):
            c.pull()
        self.assertEqual(session.request.call_count, 1)

    def test_4xx_is_not_retried(self):
        c, session = make_client(FakeResponse(404, {"error": "no such queue"}), retries=3)
        with self.assertRaises(QueueError) as ctx:
            c.pull()
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(session.request.call_count, 1)

    def test_connection_error_is_retried_then_raises(self):
        session = mock.Mock(spec=requests.Session)
        session.request.side_effect = requests.ConnectionError("refused")
        c = QueueClient(url="http://qms.test", session=session, retries=2, backoff=0)
        with self.assertRaises(QueueError) as ctx:
            c.push("k", b"x")
        self.assertIsNone(ctx.exception.status_code)
        self.assertEqual(session.request.call_count, 3)

    def test_timeout_is_passed_to_session(self):
        c, session = make_client(FakeResponse(204), timeout=1.5)
        c.pull()
        self.assertEqual(session.request.call_args.kwargs["timeout"], 1.5)


class HeaderTests(unittest.TestCase):
    def test_api_key_header_sent_when_set(self):
        c, session = make_client(FakeResponse(204), api_key="abc")
        c.pull()
        headers = session.request.call_args.kwargs["headers"]
        self.assertEqual(headers["X-API-Key"], "abc")
        self.assertEqual(headers["Content-Type"], "application/json")

    def test_no_api_key_header_when_unset(self):
        c, session = make_client(FakeResponse(204), api_key=None)
        c.pull()
        self.assertNotIn("X-API-Key", session.request.call_args.kwargs["headers"])


class SubscribeTests(unittest.TestCase):
    def test_subscribe_delivers_messages_and_survives_callback_error(self):
        payload = lambda s: base64.b64encode(s.encode()).decode()  # noqa: E731
        responses = [
            FakeResponse(200, {"message": "ok", "key": "k", "value": payload("a")}),
            FakeResponse(200, {"message": "ok", "key": "k", "value": payload("b")}),
            FakeResponse(204),
        ]
        c, _ = make_client(responses)
        seen = []
        done = threading.Event()

        def cb(key, value):
            seen.append(value)
            if value == b"a":
                raise RuntimeError("boom")
            done.set()

        thread = c.subscribe(cb, poll_interval=0.01)
        self.assertTrue(done.wait(5))
        c.stop()
        self.assertEqual(seen, [b"a", b"b"])
        self.assertFalse(thread.is_alive())
        self.assertTrue(thread.daemon)

    def test_stop_ends_idle_subscriber(self):
        c, _ = make_client(FakeResponse(204))
        thread = c.subscribe(lambda k, v: None, poll_interval=0.01)
        c.stop()
        self.assertFalse(thread.is_alive())

    def test_pull_errors_do_not_kill_subscriber(self):
        payload = base64.b64encode(b"ok").decode()
        responses = [
            requests.ConnectionError("down"),
            FakeResponse(200, {"message": "ok", "key": "k", "value": payload}),
        ]
        c, _ = make_client(responses, retries=0)
        got = threading.Event()
        c.subscribe(lambda k, v: got.set(), poll_interval=0.01)
        self.assertTrue(got.wait(5))
        c.close()


if __name__ == "__main__":
    unittest.main()
