"""Pluggable notifications: log, email (SMTP) and a generic chat webhook.

Events: run failed, run blocked, awaiting approval (and reminders past the reminder time), approval timeout,
publish gate stopped, scheduled run paused (drift / block rule), succeeded with quarantined rows or warnings.
Messages carry run id, dataset, stage, reason and links to the Airflow run and the report. Recipients come
from the dataset config. A notifier failure is logged and never fails the pipeline.
"""

from __future__ import annotations

import smtplib
from dataclasses import asdict, dataclass, field
from email.message import EmailMessage
from typing import Any, Protocol

import httpx

from rda.core.config import Settings, get_settings
from rda.core.logging import get_logger

log = get_logger(__name__)

EVENT_TITLES: dict[str, str] = {
    "run_failed": "Run failed",
    "run_blocked": "Run blocked",
    "awaiting_approval": "Run is waiting for approval",
    "approval_reminder": "Reminder: run is still waiting for approval",
    "approval_timeout": "Run failed: approval timed out",
    "gate_stopped": "Publish gate stopped the run",
    "drift_pause": "Scheduled run paused: drift detected",
    "blocked_pause": "Scheduled run paused: block rule failed",
    "succeeded_with_issues": "Run succeeded with quarantined rows or warnings",
}


@dataclass
class Message:
    event: str
    title: str
    run_id: str
    dataset: str
    stage: str | None
    state: str
    reason: str | None
    links: dict[str, str] = field(default_factory=dict)
    emails: list[str] = field(default_factory=list)
    webhooks: list[str] = field(default_factory=list)

    @property
    def subject(self) -> str:
        return f"[RDA] {self.title}: {self.dataset} ({self.run_id[:8]})"

    @property
    def body(self) -> str:
        lines = [
            self.title,
            "",
            f"Dataset: {self.dataset}",
            f"Run: {self.run_id}",
            f"State: {self.state}",
            f"Stage: {self.stage or '-'}",
            f"Reason: {self.reason or '-'}",
            "",
        ]
        lines += [f"{k}: {v}" for k, v in self.links.items()]
        return "\n".join(lines)

    def as_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d.pop("emails")
        d.pop("webhooks")
        d["subject"] = self.subject
        return d


class Notifier(Protocol):
    name: str

    def send(self, msg: Message) -> None: ...


class LogNotifier:
    name = "log"

    def send(self, msg: Message) -> None:
        log.warning(
            "notification",
            extra={
                "event": msg.event,
                "run_id": msg.run_id,
                "dataset": msg.dataset,
                "stage": msg.stage,
                "reason": msg.reason,
            },
        )


class EmailNotifier:
    name = "email"

    def __init__(self, settings: Settings) -> None:
        self.s = settings

    def send(self, msg: Message) -> None:
        if not msg.emails:
            return
        em = EmailMessage()
        em["Subject"], em["From"], em["To"] = msg.subject, self.s.smtp_from, ", ".join(msg.emails)
        em.set_content(msg.body)
        with smtplib.SMTP(self.s.smtp_host, self.s.smtp_port, timeout=20) as smtp:
            if self.s.smtp_starttls:
                smtp.starttls()
            if self.s.smtp_user and self.s.smtp_password:
                smtp.login(self.s.smtp_user, self.s.smtp_password.get_secret_value())
            smtp.send_message(em)


class WebhookNotifier:
    """Generic chat webhook: POST {"text": ..., "event": ...} (works with Slack/Teams-style incoming hooks)."""

    name = "webhook"

    def send(self, msg: Message) -> None:
        payload = {"text": f"{msg.subject}\n{msg.body}", **msg.as_dict()}
        for url in msg.webhooks:
            httpx.post(url, json=payload, timeout=15).raise_for_status()


_extra: dict[str, Notifier] = {}


def register_notifier(notifier: Notifier) -> None:
    """Add a notifier (plugin or test capture). Active when its name is in settings.notifiers."""
    _extra[notifier.name] = notifier


def unregister_notifier(name: str) -> None:
    _extra.pop(name, None)


def active_notifiers(settings: Settings) -> list[Notifier]:
    builtin: dict[str, Notifier] = {
        "log": LogNotifier(),
        "email": EmailNotifier(settings),
        "webhook": WebhookNotifier(),
    }
    builtin.update(_extra)
    return [builtin[n] for n in settings.notifiers if n in builtin]


def build_message(
    event: str, run_id: str, *, stage: str | None, reason: str | None, settings: Settings
) -> Message | None:
    from rda.core.db import session_scope
    from rda.models import Dataset, Run
    from rda.pipeline.registry import config_model, latest_config

    with session_scope() as s:
        run = s.get(Run, run_id)
        if run is None:
            return None
        ds = s.get(Dataset, run.dataset_id)
        assert ds is not None
        cfg = config_model(latest_config(s, ds.id))
        links_cfg = settings.tunables.notifications
        links = {
            "Run status": f"{links_cfg.link_base_api}/runs/{run.id}",
            "Quality report": f"{links_cfg.link_base_api}/runs/{run.id}/reports/quality_report.html",
            "Airflow": f"{links_cfg.link_base_airflow}/dags/rda__{ds.name}/grid",
        }
        return Message(
            event=event,
            title=EVENT_TITLES.get(event, event),
            run_id=run.id,
            dataset=ds.name,
            stage=stage,
            state=run.state,
            reason=reason or run.reason,
            links=links,
            emails=[str(e) for e in cfg.notifications.emails],
            webhooks=list(cfg.notifications.webhooks),
        )


def notify_event(
    event: str,
    run_id: str,
    *,
    stage: str | None = None,
    reason: str | None = None,
    settings: Settings | None = None,
) -> Message | None:
    settings = settings or get_settings()
    msg = build_message(event, run_id, stage=stage, reason=reason, settings=settings)
    if msg is None:
        return None
    for notifier in active_notifiers(settings):
        try:
            notifier.send(msg)
        except Exception as exc:  # never fail the pipeline because a notification failed
            log.error(
                "notifier failed",
                extra={"notifier": notifier.name, "event": event, "error": type(exc).__name__},
            )
    return msg
