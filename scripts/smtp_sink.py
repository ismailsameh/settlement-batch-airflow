"""Tiny SMTP catcher that saves every message as an .eml file.

A no-Docker stand-in for Mailpit, used to run the end-to-end test on a plain machine:

    python scripts/smtp_sink.py --port 1025 --maildir /tmp/maildir
    E2E_MAILDIR=/tmp/maildir pytest -m e2e
"""

from __future__ import annotations

import argparse
import signal
import time
import uuid
from pathlib import Path
from typing import Any

from aiosmtpd.controller import Controller


class MaildirHandler:
    def __init__(self, maildir: Path) -> None:
        self.maildir = maildir

    async def handle_DATA(self, server: Any, session: Any, envelope: Any) -> str:
        name = f"{time.time_ns()}-{uuid.uuid4().hex[:8]}.eml"
        temp = self.maildir / f".{name}.tmp"
        temp.write_bytes(envelope.original_content or envelope.content)
        temp.replace(self.maildir / name)
        return "250 Message accepted for delivery"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1025)
    parser.add_argument("--maildir", type=Path, default=Path("/tmp/maildir"))
    args = parser.parse_args()
    args.maildir.mkdir(parents=True, exist_ok=True)

    controller = Controller(MaildirHandler(args.maildir), hostname=args.host, port=args.port)
    controller.start()
    print(f"SMTP sink on {args.host}:{args.port}, writing to {args.maildir}", flush=True)
    stop_signals = {signal.SIGINT, signal.SIGTERM}
    signal.pthread_sigmask(signal.SIG_BLOCK, stop_signals)
    try:
        signal.sigwait(stop_signals)
    finally:
        controller.stop()


if __name__ == "__main__":
    main()
