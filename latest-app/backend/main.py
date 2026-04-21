"""
K8s Helm Dashboard — Multi-Cloud FastAPI Backend (v3.1 — GKE Autopilot support)

New in this version:
  - /api/workloads  — Deployments + StatefulSets with replica counts
                      (primary view for GCP Autopilot where nodes are managed by Google)
  - /api/projects   — now returns gke_mode: "autopilot" | "standard" | null
  - /api/pods       — autopilot pods omit node_name (ephemeral, not meaningful)
  - All other endpoints unchanged
"""

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Optional

import yaml
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from kubernetes import client as kc, watch
from kubernetes.client.rest import ApiException

from cloud_auth import get_provider, PCFCloudFoundryMode
from notifications import check_restarts, get_recent_alerts, reset_baseline

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Multi-Cloud K8s Dashboard", version="3.2.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=os.getenv("CORS_ORIGINS", "*").split(","),
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)

# ── Load projects ─────────────────────────────────────────────────────────────

PROJECTS_FILE = Path(__file__).parent / "projects.yaml"

def load_projects() -> dict:
    with open(PROJECTS_FILE) as f:
        raw = yaml.safe_load(f)
    return raw

_RAW       = load_projects()
PROJECTS   = {p["id"]: p for p in _RAW.get("projects", [])}
ALERTS_CFG = _RAW.get("alerts", {})
DEFAULT  = next((p["id"] for p in PROJECTS.values() if p.get("default")), next(iter(PROJECTS)))
logger.info("Loaded %d project(s): %s", len(PROJECTS), list(PROJECTS.keys()))
logger.info("Alerts enabled: %s", ALERTS_CFG.get("enabled", False))

# ── Helpers ───────────────────────────────────────────────────────────────────

def is_autopilot(project_id: str) -> bool:
    """True when the GCP cluster is in Autopilot mode (no node management)."""
    return PROJECTS.get(project_id, {}).get("gke_mode") == "autopilot"

@lru_cache(maxsize=None)
def _k8s_clients(project_id: str):
    proj = _get_proj(project_id)
    try:
        return get_provider(proj).k8s_clients()
    except PCFCloudFoundryMode:
        raise HTTPException(400, f"Project '{project_id}' is PCF/CF — use /api/cf/* endpoints")

@lru_cache(maxsize=None)
def _cf_client(project_id: str):
    from cloud_auth import PCFAuthProvider
    return PCFAuthProvider(_get_proj(project_id)).build_cf_client()

def _get_proj(project_id: str) -> dict:
    p = PROJECTS.get(project_id)
    if not p:
        raise HTTPException(404, f"Project '{project_id}' not found in projects.yaml")
    return p

def _provider(project_id: str):
    return get_provider(_get_proj(project_id))

def time_ago(dt: Optional[datetime]) -> str:
    if not dt: return "—"
    if dt.tzinfo is None: dt = dt.replace(tzinfo=timezone.utc)
    s = int((datetime.now(timezone.utc) - dt).total_seconds())
    if s < 60:    return f"{s}s ago"
    if s < 3600:  return f"{s // 60}m ago"
    if s < 86400: return f"{s // 3600}h ago"
    return f"{s // 86400}d ago"

def pod_status(pod) -> str:
    if pod.metadata.deletion_timestamp: return "Terminating"
    phase = pod.status.phase or "Unknown"
    if phase == "Running":
        for cs in (pod.status.container_statuses or []):
            if cs.state and cs.state.waiting and cs.state.waiting.reason:
                return cs.state.waiting.reason
    return phase

def extract_version(containers: list) -> str:
    """Pull the image tag from the first container as the version string."""
    if not containers:
        return "—"
    image = containers[0].image or ""
    return image.split(":")[-1] if ":" in image else "latest"

# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/api/health")
async def health():
    return {"status": "ok", "version": "3.2.0",
            "projects": list(PROJECTS.keys()),
            "alerts_enabled": ALERTS_CFG.get("enabled", False),
            "timestamp": datetime.now(timezone.utc).isoformat()}

# ── Background restart poller ─────────────────────────────────────────────────

async def _alert_poll_loop():
    """Periodically scan all projects for pod restart deltas and fire alerts."""
    interval = ALERTS_CFG.get("poll_interval_seconds", 60)
    logger.info("Alert poller started — interval %ds", interval)
    await asyncio.sleep(15)   # initial delay so the API is ready

    while True:
        for project_id, proj in PROJECTS.items():
            # Skip CF-only projects (no pods to monitor)
            if proj.get("pcf_type") == "cf":
                continue
            try:
                core, _, _ = _k8s_clients(project_id)
                pod_list = core.list_pod_for_all_namespaces().items

                pods = []
                for pod in pod_list:
                    css = pod.status.container_statuses or []
                    pods.append({
                        "namespace": pod.metadata.namespace,
                        "name":      pod.metadata.name,
                        "restarts":  sum(c.restart_count for c in css),
                    })
                await check_restarts(project_id, pods, ALERTS_CFG)
            except Exception as e:
                logger.warning("Alert poll failed for %s: %s", project_id, e)
        await asyncio.sleep(interval)


@app.on_event("startup")
async def _on_startup():
    if ALERTS_CFG.get("enabled", False):
        asyncio.create_task(_alert_poll_loop())

# ── Alerts API (frontend polls this for in-app banners) ──────────────────────

@app.get("/api/alerts")
async def list_alerts(since: Optional[str] = None):
    """
    Return recent alerts from the in-memory ring buffer.
    Frontend passes ?since=<lastSeenId> to fetch only newer alerts.
    """
    return {
        "alerts": get_recent_alerts(since),
        "config": {
            "enabled":              ALERTS_CFG.get("enabled", False),
            "poll_interval_seconds": ALERTS_CFG.get("poll_interval_seconds", 60),
            "teams_configured":     bool(ALERTS_CFG.get("teams_webhook_url")),
            "email_configured":     bool(ALERTS_CFG.get("email_recipients") and ALERTS_CFG.get("smtp", {}).get("host")),
        }
    }

@app.post("/api/alerts/reset-baseline")
async def reset_alert_baseline():
    """Clear the in-memory restart snapshot (after a deployment, say)."""
    reset_baseline()
    return {"message": "Baseline reset — next poll will re-establish counts"}

# ── Projects ──────────────────────────────────────────────────────────────────

@app.get("/api/projects")
async def list_projects():
    return [
        {
            "id":           p["id"],
            "display_name": p["display_name"],
            "cloud":        p.get("cloud", "gcp"),
            "gke_mode":     p.get("gke_mode"),           # "autopilot" | "standard" | null
            "pcf_type":     p.get("pcf_type"),
            "cluster_name": p.get("cluster_name") or p.get("cf_api_endpoint", ""),
            "region":       p.get("region", ""),
            "default":      p.get("default", False),
        }
        for p in PROJECTS.values()
    ]

# ── Namespaces ────────────────────────────────────────────────────────────────

@app.get("/api/namespaces")
async def list_namespaces(project: str = Query(DEFAULT)):
    core, _, _ = _k8s_clients(project)
    try:
        return [{"name": ns.metadata.name, "status": ns.status.phase,
                 "age": time_ago(ns.metadata.creation_timestamp)}
                for ns in core.list_namespace().items]
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── Workloads (Deployments + StatefulSets) ────────────────────────────────────
# Primary view for GCP Autopilot. Also available for Standard/EKS/TKG.

@app.get("/api/workloads")
async def list_workloads(
    project: str  = Query(DEFAULT),
    namespace: str = Query(""),
):
    """
    Returns Deployments and StatefulSets with:
      - desired / ready / available replica counts
      - deployed image version (tag)
      - rollout status
      - last update time

    For GCP Autopilot this is the primary workload view since nodes are
    managed by Google and not meaningful to expose.
    """
    _, apps, _ = _k8s_clients(project)
    result = []

    try:
        # ── Deployments ──────────────────────────────────────────────────────
        deps = (apps.list_namespaced_deployment(namespace)
                if namespace and namespace != "all"
                else apps.list_deployment_for_all_namespaces())

        for d in deps.items:
            spec    = d.spec
            status  = d.status
            desired = spec.replicas or 0
            ready   = status.ready_replicas or 0
            avail   = status.available_replicas or 0
            updated = status.updated_replicas or 0

            # Determine rollout health
            if ready == desired and desired > 0:
                health = "healthy"
            elif ready == 0:
                health = "unavailable"
            else:
                health = "degraded"

            # Rolling update in progress?
            rolling = updated < desired

            version = extract_version(spec.template.spec.containers)

            # Conditions
            conds = {c.type: c for c in (status.conditions or [])}
            progressing = conds.get("Progressing")
            available   = conds.get("Available")

            result.append({
                "kind":        "Deployment",
                "name":        d.metadata.name,
                "namespace":   d.metadata.namespace,
                "version":     version,
                "desired":     desired,
                "ready":       ready,
                "available":   avail,
                "updated":     updated,
                "health":      health,
                "rolling":     rolling,
                "age":         time_ago(d.metadata.creation_timestamp),
                "images":      [c.image for c in spec.template.spec.containers],
                "project":     project,
                "gke_mode":    _get_proj(project).get("gke_mode"),
            })

        # ── StatefulSets ─────────────────────────────────────────────────────
        ssets = (apps.list_namespaced_stateful_set(namespace)
                 if namespace and namespace != "all"
                 else apps.list_stateful_set_for_all_namespaces())

        for s in ssets.items:
            desired = s.spec.replicas or 0
            ready   = s.status.ready_replicas or 0
            updated = s.status.updated_replicas or 0
            health  = "healthy" if ready == desired and desired > 0 else ("unavailable" if ready == 0 else "degraded")

            result.append({
                "kind":      "StatefulSet",
                "name":      s.metadata.name,
                "namespace": s.metadata.namespace,
                "version":   extract_version(s.spec.template.spec.containers),
                "desired":   desired,
                "ready":     ready,
                "available": ready,
                "updated":   updated,
                "health":    health,
                "rolling":   updated < desired,
                "age":       time_ago(s.metadata.creation_timestamp),
                "images":    [c.image for c in s.spec.template.spec.containers],
                "project":   project,
                "gke_mode":  _get_proj(project).get("gke_mode"),
            })

        # ── DaemonSets (Standard only — not available on Autopilot) ──────────
        if not is_autopilot(project):
            dsets = (apps.list_namespaced_daemon_set(namespace)
                     if namespace and namespace != "all"
                     else apps.list_daemon_set_for_all_namespaces())
            for ds in dsets.items:
                desired = ds.status.desired_number_scheduled or 0
                ready   = ds.status.number_ready or 0
                result.append({
                    "kind":      "DaemonSet",
                    "name":      ds.metadata.name,
                    "namespace": ds.metadata.namespace,
                    "version":   extract_version(ds.spec.template.spec.containers),
                    "desired":   desired,
                    "ready":     ready,
                    "available": ready,
                    "updated":   ds.status.updated_number_scheduled or 0,
                    "health":    "healthy" if ready == desired else "degraded",
                    "rolling":   False,
                    "age":       time_ago(ds.metadata.creation_timestamp),
                    "images":    [c.image for c in ds.spec.template.spec.containers],
                    "project":   project,
                    "gke_mode":  None,
                })

        return result

    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── Helm releases ─────────────────────────────────────────────────────────────

@app.get("/api/releases")
async def list_helm_releases(project: str = Query(DEFAULT), namespace: str = Query("")):
    provider = _provider(project)
    cmd  = ["helm", "list", "--output", "json"]
    cmd += provider.helm_context_flags()
    cmd += (["--namespace", namespace] if namespace and namespace != "all" else ["--all-namespaces"])
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise HTTPException(500, stderr.decode())
        return [{**r, "project": project,
                 "name": r.get("name"), "namespace": r.get("namespace"),
                 "revision": r.get("revision"), "status": r.get("status"),
                 "chart": r.get("chart"), "app_version": r.get("app_version"),
                 "updated": r.get("updated")}
                for r in json.loads(stdout.decode() or "[]")]
    except FileNotFoundError:
        raise HTTPException(500, "`helm` not found in PATH")

# ── Pods ──────────────────────────────────────────────────────────────────────

@app.get("/api/pods")
async def list_pods(project: str = Query(DEFAULT), namespace: str = Query("")):
    core, _, _ = _k8s_clients(project)
    autopilot  = is_autopilot(project)
    try:
        pod_list = (core.list_namespaced_pod(namespace)
                    if namespace and namespace != "all"
                    else core.list_pod_for_all_namespaces())
        result = []
        for pod in pod_list.items:
            css = pod.status.container_statuses or []
            result.append({
                "name":      pod.metadata.name,
                "namespace": pod.metadata.namespace,
                "status":    pod_status(pod),
                "ready":     f"{sum(1 for c in css if c.ready)}/{len(pod.spec.containers)}",
                "restarts":  sum(c.restart_count for c in css),
                "age":       time_ago(pod.metadata.creation_timestamp),
                # For Autopilot: node is ephemeral & Google-managed — show "autopilot"
                "node":      "autopilot-managed" if autopilot else (pod.spec.node_name or "<none>"),
                "images":    [c.image for c in pod.spec.containers],
                "project":   project,
                "gke_mode":  "autopilot" if autopilot else _get_proj(project).get("gke_mode"),
            })
        return result
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── Pod logs ──────────────────────────────────────────────────────────────────

@app.get("/api/pods/{namespace}/{pod_name}/logs")
async def get_pod_logs(namespace: str, pod_name: str,
                       project: str = Query(DEFAULT),
                       container: Optional[str] = None,
                       tail_lines: int = Query(200, le=2000),
                       follow: bool = False):
    core, _, _ = _k8s_clients(project)
    kwargs = dict(namespace=namespace, name=pod_name,
                  tail_lines=tail_lines, timestamps=True, _preload_content=False)
    if container: kwargs["container"] = container
    try:
        if follow:
            kwargs["follow"] = True
            async def stream():
                w = watch.Watch()
                for line in w.stream(core.read_namespaced_pod_log, **kwargs):
                    yield f"data: {line}\n\n"
                    await asyncio.sleep(0)
            return StreamingResponse(stream(), media_type="text/event-stream")
        resp = core.read_namespaced_pod_log(**kwargs)
        text = resp if isinstance(resp, str) else resp.data.decode()
        return {"logs": text.split("\n")}
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── Rolling restart ───────────────────────────────────────────────────────────

@app.post("/api/deployments/{namespace}/{name}/restart")
async def rolling_restart(namespace: str, name: str, project: str = Query(DEFAULT)):
    _, apps, _ = _k8s_clients(project)
    now = datetime.now(timezone.utc).isoformat()
    patch = {"spec": {"template": {"metadata": {"annotations":
                {"kubectl.kubernetes.io/restartedAt": now}}}}}
    try:
        apps.patch_namespaced_deployment(name=name, namespace=namespace, body=patch)
        return {"message": f"Rolling restart triggered for {name}",
                "project": project, "timestamp": now}
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── Scale deployment ──────────────────────────────────────────────────────────

@app.post("/api/deployments/{namespace}/{name}/scale")
async def scale_deployment(namespace: str, name: str,
                           replicas: int = Query(..., ge=0, le=50),
                           project: str = Query(DEFAULT)):
    """
    Scale a deployment to a given replica count.
    For GCP Autopilot, scaling triggers automatic node provisioning by Google.
    """
    _, apps, _ = _k8s_clients(project)
    try:
        apps.patch_namespaced_deployment(
            name=name, namespace=namespace,
            body={"spec": {"replicas": replicas}})
        autopilot_note = (
            " (Autopilot will provision nodes automatically)"
            if is_autopilot(project) else ""
        )
        return {"message": f"Scaled {name} to {replicas} replicas{autopilot_note}",
                "project": project, "replicas": replicas}
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── CronJobs ──────────────────────────────────────────────────────────────────

@app.get("/api/cronjobs")
async def list_cronjobs(project: str = Query(DEFAULT), namespace: str = Query("")):
    _, _, batch = _k8s_clients(project)
    try:
        cj_list  = (batch.list_namespaced_cron_job(namespace)
                    if namespace and namespace != "all"
                    else batch.list_cron_job_for_all_namespaces())
        job_list = (batch.list_namespaced_job(namespace)
                    if namespace and namespace != "all"
                    else batch.list_job_for_all_namespaces())

        recent: dict = {}
        for job in job_list.items:
            for ref in (job.metadata.owner_references or []):
                if ref.kind == "CronJob":
                    ex = recent.get(ref.name)
                    if ex is None or (job.status.start_time and
                       (ex.status.start_time is None or
                        job.status.start_time > ex.status.start_time)):
                        recent[ref.name] = job

        result = []
        for cj in cj_list.items:
            lj = recent.get(cj.metadata.name)
            last_status = duration = "—"
            last_run = time_ago(cj.status.last_schedule_time) if cj.status.last_schedule_time else "never"
            if lj:
                conds = lj.status.conditions or []
                failed    = any(c.type == "Failed"   and c.status == "True" for c in conds)
                succeeded = any(c.type == "Complete" and c.status == "True" for c in conds)
                last_status = "Failed" if failed else ("Succeeded" if succeeded else "Running")
                if lj.status.start_time and lj.status.completion_time:
                    secs = int((lj.status.completion_time - lj.status.start_time).total_seconds())
                    duration = f"{secs // 60}m {secs % 60}s" if secs >= 60 else f"{secs}s"
            result.append({
                "name":        cj.metadata.name,
                "namespace":   cj.metadata.namespace,
                "schedule":    cj.spec.schedule,
                "suspend":     cj.spec.suspend or False,
                "last_run":    last_run,
                "last_status": last_status,
                "duration":    duration,
                "active":      len(cj.status.active or []),
                "project":     project,
            })
        return result
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

@app.post("/api/cronjobs/{namespace}/{cron_name}/trigger")
async def trigger_cronjob(namespace: str, cron_name: str, project: str = Query(DEFAULT)):
    _, _, batch = _k8s_clients(project)
    try:
        cj      = batch.read_namespaced_cron_job(name=cron_name, namespace=namespace)
        now_str = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        job     = kc.V1Job(
            api_version="batch/v1", kind="Job",
            metadata=kc.V1ObjectMeta(
                name=f"{cron_name}-manual-{now_str}", namespace=namespace,
                annotations={"cronjob.kubernetes.io/instantiate": "manual"},
                owner_references=[kc.V1OwnerReference(
                    api_version="batch/v1", kind="CronJob",
                    name=cj.metadata.name, uid=cj.metadata.uid,
                    block_owner_deletion=True, controller=True)],
            ),
            spec=cj.spec.job_template.spec,
        )
        created = batch.create_namespaced_job(namespace=namespace, body=job)
        return {"message": f"Job {created.metadata.name} created", "project": project}
    except ApiException as e:
        raise HTTPException(e.status, e.reason)

# ── PCF / Cloud Foundry ───────────────────────────────────────────────────────

@app.get("/api/cf/apps")
async def cf_list_apps(project: str = Query(DEFAULT)):
    proj = _get_proj(project)
    if proj.get("pcf_type") != "cf":
        raise HTTPException(400, "Only for pcf_type: cf projects")
    cf = _cf_client(project)
    try:
        return [{"name": a["name"], "state": a["state"], "guid": a["guid"],
                 "updated_at": a.get("updated_at"), "project": project}
                for a in cf.v3.apps.list(**{
                    "organization_names": proj.get("cf_org",""),
                    "space_names":        proj.get("cf_space",""),
                })]
    except Exception as e:
        raise HTTPException(500, str(e))
