"""Emit one notification per observed freshness incident."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from email.message import EmailMessage
from smtplib import SMTP, SMTPException

FRESHNESS_LIMIT_SECONDS = 30


@dataclass
class FreshnessAlert:
    active: bool = False

    def update(self, oldest_wait: float | None, visibility_checked: bool) -> str | None:
        overdue = oldest_wait is not None and oldest_wait > FRESHNESS_LIMIT_SECONDS
        if overdue and not self.active:
            self.active = True
            return "freshness_alert"
        # A failed database check cannot establish that an overdue file cleared.
        if self.active and not overdue and visibility_checked:
            self.active = False
            return "freshness_clear"
        return None


class MailpitDelivery:
    """Deliver local email in order, retaining messages on SMTP failure."""

    def __init__(self) -> None:
        self.pending: deque[EmailMessage] = deque()

    def enqueue(
        self, transition: str, feed: str, at: str, pending: int,
        oldest: str | None, wait: float | None,
    ) -> None:
        title = "Freshness alert" if transition == "freshness_alert" else "Freshness cleared"
        wait_text = f"{wait:.1f} seconds" if wait is not None else "none"
        action = (
            "Check whether the oldest file is in the Spark ready folder. Then check ingestion and PostgreSQL."
            if transition == "freshness_alert"
            else "PostgreSQL confirmed there are no overdue files left in the observed backlog."
        )
        self.enqueue_message(
            f"{title} | {feed}",
            f"{title}\nFeed: {feed}\nObserved at: {at}\n"
            f"Threshold: {FRESHNESS_LIMIT_SECONDS} seconds\nPending files: {pending}\n"
            f"Oldest pending file: {oldest or 'none'}\nObserved wait: {wait_text}\n\n{action}\n",
        )

    def enqueue_message(
        self, subject: str, body: str, *,
        sender: str = "freshness-monitor@kloudkart.test",
        recipients: str = "pipeline-on-call@kloudkart.test",
    ) -> None:
        message = EmailMessage()
        message["From"] = sender
        message["To"] = recipients
        message["Subject"] = subject
        message.set_content(body)
        self.pending.append(message)

    def flush(self) -> tuple[list[str], bool]:
        sent: list[str] = []
        if not self.pending:
            return sent, True
        try:
            with SMTP("mailpit", 1025, timeout=2) as smtp:
                while self.pending:
                    message = self.pending[0]
                    smtp.send_message(message)
                    self.pending.popleft()
                    sent.append(str(message["Subject"]))
        except (OSError, SMTPException):
            return sent, not self.pending
        return sent, True
