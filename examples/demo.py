"""Usage demo for the QMS client. Talks to a live server: run it by hand, not in CI.

    QMS_URL=http://localhost:8000 python examples/demo.py
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from client import QueueClient, QueueError  # noqa: E402


def push_messages(client: QueueClient, queue: str, count: int = 10) -> None:
    for i in range(count):
        message = f"demo message {i}".encode("utf-8")
        try:
            client.push(queue, message)
            print(f"pushed {message!r} to {queue}")
        except QueueError as exc:
            print(f"push failed: {exc}")


def on_message(key: str, value: bytes) -> None:
    print(f"received from {key}: {value!r}")


def main() -> None:
    client = QueueClient()  # QMS_URL / QMS_API_KEY from the environment
    client.subscribe(on_message, poll_interval=0.2)
    push_messages(client, "demo-queue", 10)
    time.sleep(3)  # give the subscriber time to drain
    client.close()


if __name__ == "__main__":
    main()
