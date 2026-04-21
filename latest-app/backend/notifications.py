"""
notifications.py — Restart alert engine.

Polls pods on a fixed interval, compares restart counts to the previous snapshot,
and fires alerts to:
  - Microsoft Teams webhook
  - SMTP email
  - In-app banner (via /api/alerts endpoint that the frontend polls)

Configured via projects.yaml under the global `alerts:` block.
"""

import asyncio
import logging
import os
import smtplib
from collections import deque
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from email.mime.text import MIMEText
from typing import Optional

import httpx

logger = logging.getLogger(__name__)

# ── In-memory ring buffer of recent alerts (UI polls this) ────────────────────

_ALERTS: deque = deque(maxlen=200)

# ── Snapshot of last-seen restart counts per pod across all projects ──────────
# Key: (project_id, namespace, pod_name) → restart_count

_LAST_RESTARTS: dict = {}


@dataclass
class Alert:
    id:          str
    timestamp:   str
    project:     str
    namespace:   str
    pod:         str
    workload:    str
    severity:    str           # "info" | "warning" | "critical"
    title:       str
    message:     str
    restarts:    int
    delta:       int           # how many restarts since last poll


def get_recent_alerts(since_id: Optional[str] = None) -> list:
    """Return alerts newer than `since_id` (or all if None)."""
    if not since_id:
        return [asdict(a) for a in _ALERTS]
    out = []
    for a in _ALERTS:
        if a.id == since_id:
            return out
        out.append(asdict(a))
    return out


def _alert_severity(delta: int, total: int) -> str:
    if total >= 5 or delta >= 3:
        return "critical"
    if total >= 2 or delta >= 1:
        return "warning"
    return "info"


# ── Notifier sinks ────────────────────────────────────────────────────────────

async def notify_teams(webhook_url: str, alert: Alert) -> None:
    """Post an Adaptive Card to a Microsoft Teams Incoming Webhook."""
    color = {"critical": "FF5252", "warning": "FFAB40", "info": "40C4FF"}.get(alert.severity, "888888")

    payload = {
        "@type": "MessageCard",
        "@context": "https://schema.org/extensions",
        "summary": alert.title,
        "themeColor": color,
        "title": f"{alert.severity.upper()}: {alert.title}",
        "sections": [{
            "activityTitle": alert.workload or alert.pod,
            "activitySubtitle": f"{alert.project} · {alert.namespace}",
            "facts": [
                {"name": "Pod",        "value": alert.pod},
                {"name": "Restarts",   "value": f"{alert.restarts} (+{alert.delta})"},
                {"name": "Time",       "value": alert.timestamp},
            ],
            "text": alert.message,
        }],
    }
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.post(webhook_url, json=payload)
            r.raise_for_status()
        logger.info("[Teams] alert sent: %s", alert.id)
    except Exception as e:
        logger.error("[Teams] send failed: %s", e)


def notify_email(smtp_cfg: dict, recipients: list, alert: Alert) -> None:
    """Send a plain HTML email via SMTP."""
    body = f"""
    <html><body style="font-family:Arial,sans-serif;color:#222">
      <h2 style="color:{'#A32D2D' if alert.severity=='critical' else '#854F0B' if alert.severity=='warning' else '#185FA5'}">
        {alert.severity.upper()}: {alert.title}
      </h2>
      <p><b>Project:</b> {alert.project}<br>
         <b>Namespace:</b> {alert.namespace}<br>
         <b>Pod:</b> {alert.pod}<br>
         <b>Restarts:</b> {alert.restarts} (+{alert.delta} since last check)<br>
         <b>Time:</b> {alert.timestamp}</p>
      <p>{alert.message}</p>
    </body></html>
    """
    msg = MIMEText(body, "html")
    msg["Subject"] = f"[{alert.severity.upper()}] {alert.title}"
    msg["From"] = smtp_cfg.get("from_address", "k8s-dashboard@noreply")
    msg["To"]   = ", ".join(recipients)

    try:
        host = smtp_cfg["host"]
        port = smtp_cfg.get("port", 587)
        user = smtp_cfg.get("username") or os.environ.get("SMTP_USERNAME", "")
        pwd  = os.environ.get(smtp_cfg.get("password_env", "SMTP_PASSWORD"), "")
        use_tls = smtp_cfg.get("use_tls", True)

        with smtplib.SMTP(host, port) as s:
            if use_tls:
                s.starttls()
            if user:
                s.login(user, pwd)
            s.sendmail(msg["From"], recipients, msg.as_string())
        logger.info("[Email] alert sent: %s", alert.id)
    except Exception as e:
        logger.error("[Email] send failed: %s", e)


# ── Detection loop ────────────────────────────────────────────────────────────

async def check_restarts(project_id: str, pod_list: list, alerts_cfg: dict) -> None:
    """
    Compare current pod restart counts to the previous snapshot.
    Generate alerts for any deltas, push them to the ring buffer, and fan out
    to Teams + Email if configured.
    """
    teams_url   = alerts_cfg.get("teams_webhook_url", "")
    email_to    = alerts_cfg.get("email_recipients", [])
    smtp_cfg    = alerts_cfg.get("smtp", {})

    # Determine suppression rules
    min_total   = alerts_cfg.get("min_total_restarts", 1)   # don't alert below this
    suppress_ns = set(alerts_cfg.get("ignore_namespaces", []))

    new_alerts = []

    for pod in pod_list:
        ns      = pod.get("namespace", "")
        name    = pod.get("name", "")
        rst_now = int(pod.get("restarts", 0) or 0)

        if ns in suppress_ns:
            continue

        key = (project_id, ns, name)
        last = _LAST_RESTARTS.get(key)
        _LAST_RESTARTS[key] = rst_now

        # First time we see the pod — record baseline, don't alert
        if last is None:
            continue

        delta = rst_now - last
        if delta <= 0:
            continue
        if rst_now < min_total:
            continue

        workload = "-".join(name.split("-")[:-2]) if name.count("-") >= 2 else name
        severity = _alert_severity(delta, rst_now)
        ts_now   = datetime.now(timezone.utc).isoformat()

        alert = Alert(
            id=        f"{project_id}-{ns}-{name}-{rst_now}",
            timestamp= ts_now,
            project=   project_id,
            namespace= ns,
            pod=       name,
            workload=  workload,
            severity=  severity,
            title=     f"Pod {name} restarted",
            message=   f"Pod has {rst_now} total restarts (+{delta} new). "
                       f"Investigate the workload {workload} in namespace {ns}.",
            restarts=  rst_now,
            delta=     delta,
        )

        _ALERTS.appendleft(alert)
        new_alerts.append(alert)

    # Fan out to external sinks
    for alert in new_alerts:
        if teams_url:
            asyncio.create_task(notify_teams(teams_url, alert))
        if email_to and smtp_cfg.get("host"):
            # SMTP is sync — run in thread to avoid blocking
            asyncio.create_task(asyncio.to_thread(notify_email, smtp_cfg, email_to, alert))


def reset_baseline() -> None:
    """Wipe the in-memory restart snapshot (useful after deployments)."""
    _LAST_RESTARTS.clear()
    logger.info("Restart baseline reset")
