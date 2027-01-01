"""Optional write actions, all off by default.

An action runs only after an operator-key holder reviews it and confirms the
single-use code for exactly what was reviewed. Source banking tables are never
written; notes go to a separate table owned by this app.
"""

import hmac
import json
import logging
import os
import re
import secrets
import ssl
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPSHandler, Request, build_opener

import trino

import auth
import workflows

LOG = logging.getLogger("axon-workbench")
ROOT = Path(__file__).resolve().parent
KEY_MINIMUM = 16
CONFIRM_SECONDS = 120
LOCK_AFTER, LOCK_SECONDS = 5, 300
NOTE_LIMIT = 500
NOTE_STATUSES = ("No status change", "Open", "In progress", "Resolved")
SOURCE_SCHEMAS = ("core_banking_db", "branch_management_db", "callcenter_data_s3", "campaign_details",
                  "task_management_db", "hr_management_db", "footfall_db", "information_schema")

ACTIONS = {
    "note": {"name": "Add a service note or status", "flag": "AXON_ACTION_NOTES_ENABLED"},
    "cde": {"name": "Run a CDE Spark job", "flag": "AXON_ACTION_CDE_ENABLED", "allow": "AXON_ACTION_CDE_JOBS",
            "url": "AWC_RESOURCES_ENGINEERING_URL", "token": "AWC_ACTIONS_ENGINEERING_TOKEN"},
    "airflow": {"name": "Trigger an Airflow workflow", "flag": "AXON_ACTION_AIRFLOW_ENABLED", "allow": "AXON_ACTION_AIRFLOW_DAGS",
                "url": "AWC_RESOURCES_ORCHESTRATOR_URL", "token": "AWC_ACTIONS_ORCHESTRATOR_TOKEN"},
    "dataflow": {"name": "Start or stop a DataFlow flow", "flag": "AXON_ACTION_DATAFLOW_ENABLED", "allow": "AXON_ACTION_DATAFLOW_GROUPS",
                 "url": "AWC_RESOURCES_DATAFLOW_URL", "token": "AWC_ACTIONS_DATAFLOW_TOKEN"},
}


class ActionError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


_lock = threading.Lock()
_pending = {}
_failures = []


def _env(name):
    return os.environ.get(name, "").strip()


def _allowed(action):
    return [value.strip() for value in _env(ACTIONS[action]["allow"]).split(",") if value.strip()]


def _notes_table():
    parts = _env("AXON_NOTES_TABLE").split(".")
    if len(parts) != 3 or not all(re.fullmatch(r"[a-z_][a-z0-9_]*", part) for part in parts):
        return None
    return None if parts[1] in SOURCE_SCHEMAS else ".".join(parts)


def _problems(action):
    spec, problems = ACTIONS[action], []
    if _env(spec["flag"]).lower() != "true":
        problems.append(f"Set {spec['flag']}=true")
    if len(_env("AXON_ACTIONS_OPERATOR_KEY")) < KEY_MINIMUM:
        problems.append(f"Set AXON_ACTIONS_OPERATOR_KEY to a secret of at least {KEY_MINIMUM} characters")
    if _env("AXON_DATA_SOURCE").lower() == "sample":
        problems.append("Run the server against Live Trino (AXON_DATA_SOURCE=trino); the sample server never writes")
    if action == "note":
        if not _notes_table():
            problems.append("Create the app-owned notes table and set AXON_NOTES_TABLE=catalog.schema.table "
                            "(not a source-data schema)")
        if not (_env("TRINO_HOST") and _env("TRINO_USER")):
            problems.append("Configure the Trino connection")
        return problems
    url = urlsplit(_env(spec["url"]))
    if url.scheme != "https" or not url.hostname or url.username or url.password or url.query or url.fragment:
        problems.append(f"Set {spec['url']} to the approved HTTPS API base")
    if not _env(spec["token"]):
        problems.append(f"Set {spec['token']} to a token allowed to perform this action")
    if not _allowed(action):
        problems.append(f"List the permitted targets in {spec['allow']}")
    return problems


def describe():
    result = []
    for action, spec in ACTIONS.items():
        problems = _problems(action)
        result.append({"id": action, "name": spec["name"], "enabled": not problems, "problems": problems,
                       "targets": _allowed(action) if not problems and "allow" in spec else []})
    return {"actions": result, "note_statuses": list(NOTE_STATUSES), "note_limit": NOTE_LIMIT}


def check_key(supplied):
    expected = _env("AXON_ACTIONS_OPERATOR_KEY")
    with _lock:
        now = time.monotonic()
        _failures[:] = [moment for moment in _failures if now - moment < LOCK_SECONDS]
        if len(_failures) >= LOCK_AFTER:
            raise ActionError(429, "Too many wrong operator keys. Wait five minutes.")
        if len(expected) < KEY_MINIMUM or not hmac.compare_digest(supplied.encode(), expected.encode()):
            _failures.append(now)
            raise ActionError(401, "Operator key not accepted.")


def _call(action, method, path, body=None):
    spec = ACTIONS[action]
    context = ssl.create_default_context(cafile=_env("AWC_CA_BUNDLE") or None)
    opener = build_opener(HTTPSHandler(context=context), auth.NoRedirect())
    headers = {"Accept": "application/json", "Authorization": f"Bearer {_env(spec['token'])}"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    request = Request(_env(spec["url"]).rstrip("/") + path, data=data, headers=headers, method=method)
    with opener.open(request, timeout=20) as response:
        return json.loads(response.read(2_000_000))


def _query(sql, values):
    connection = workflows.connection()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql, values)
            return cursor.fetchall()
        finally:
            cursor.close()
    finally:
        connection.close()


def _plan_note(params):
    record = str(params.get("target", "")).strip()
    if not re.fullmatch(r"[0-9]{1,18}", record):
        raise ActionError(400, "Enter the numeric feedback ID of a service request.")
    status = params.get("status") or NOTE_STATUSES[0]
    note = str(params.get("note", "")).strip()
    if status not in NOTE_STATUSES:
        raise ActionError(400, "Choose a listed status.")
    if len(note) > NOTE_LIMIT or not (note or status != NOTE_STATUSES[0]):
        raise ActionError(400, f"Enter a note of up to {NOTE_LIMIT} characters, choose a status, or both.")
    table = _notes_table()
    rows = _query("SELECT feedback_type, feedback_status FROM glue.core_banking_db.feedback WHERE feedback_id = ? LIMIT 1",
                  [int(record)])
    if not rows:
        raise ActionError(404, "No live service request has that feedback ID.")
    history = _query(f"SELECT cast(created_at AS varchar), operator, status, note FROM {table} "
                     "WHERE feedback_id = ? ORDER BY created_at DESC LIMIT 10", [int(record)])
    return {
        "target": f"Service request {record} ({rows[0][0]}; source status {rows[0][1]})",
        "effect": f"Appends one row to {table}. The source banking tables and the request's source status do not change. "
                  "The row cannot be edited or removed from this app.",
        "details": [f"App status: {status}", f"Note: {note or '(none)'}"],
        "history": [" · ".join(str(value) for value in row if value) for row in history],
        "params": {"record": int(record), "status": status, "note": note, "table": table},
    }


def _target(action, params):
    target = str(params.get("target", "")).strip()
    if target not in _allowed(action):
        raise ActionError(403, "That target is not on the server's allowlist.")
    return target


def _plan_cde(params):
    job = _target("cde", params)
    found = _call("cde", "GET", f"/jobs/{quote(job, safe='')}")
    return {
        "target": f"CDE job {found['name']} ({found.get('type', 'unknown')})",
        "effect": "Starts one new run with the job's saved configuration. It consumes compute and writes whatever the job writes. "
                  "This app cannot cancel it.",
        "details": [], "history": [], "params": {"job": job},
    }


def _plan_airflow(params):
    dag = _target("airflow", params)
    found = _call("airflow", "GET", f"/dags/{quote(dag, safe='')}")
    paused = found["is_paused"]
    return {
        "target": f"Airflow DAG {found['dag_id']} ({'paused' if paused else 'not paused'})",
        "effect": "Creates one DAG run. Its tasks can start jobs and change downstream data. This app cannot cancel it."
                  + (" The DAG is paused, so the run will stay queued until someone unpauses it." if paused else ""),
        "details": [], "history": [], "params": {"dag": dag},
    }


def _plan_dataflow(params):
    group = _target("dataflow", params)
    state = params.get("state")
    if group == "root" or state not in ("RUNNING", "STOPPED"):
        raise ActionError(400, "Choose start or stop for a specific flow, not the root canvas.")
    found = _call("dataflow", "GET", f"/process-groups/{quote(group, safe='')}")
    counts = ", ".join(f"{int(found.get(f'{name}Count', 0))} {name}" for name in ("running", "stopped", "invalid", "disabled"))
    verb = "Starts" if state == "RUNNING" else "Stops"
    risk = ("including any that were stopped on purpose; ingestion resumes and may write duplicate or unexpected data."
            if state == "RUNNING" else "interrupting ingestion until someone starts the flow again.")
    return {
        "target": f"DataFlow process group {found['component']['name']} ({group})",
        "effect": f"{verb} every component in this group that the token may operate, {risk}",
        "details": [f"Current processors: {counts}"], "history": [], "params": {"group": group, "state": state},
    }


PLANS = {"note": _plan_note, "cde": _plan_cde, "airflow": _plan_airflow, "dataflow": _plan_dataflow}


def _ready(action):
    if action not in ACTIONS:
        raise ActionError(400, "Unknown action.")
    if _problems(action):
        raise ActionError(403, "This action is not enabled on the server.")


def preview(params):
    action = params.get("action")
    _ready(action)
    try:
        plan = PLANS[action](params)
    except ActionError:
        raise
    except HTTPError as exc:
        raise ActionError(502, f"The service refused to show the target (HTTP {exc.code}). Check the token's permissions "
                               "and the API base URL. Nothing was changed.") from exc
    except Exception as exc:
        LOG.warning("Action preview failed for %s", action, exc_info=True)
        raise ActionError(502, "The target could not be read, so the action cannot be offered. Check permissions, "
                               "configuration and server logs. Nothing was changed.") from exc
    code = secrets.token_urlsafe(24)
    with _lock:
        now = time.monotonic()
        for stale in [key for key, value in _pending.items() if value["expires"] < now]:
            del _pending[stale]
        _pending[code] = {"action": action, "target": plan["target"], "params": plan.pop("params"),
                          "expires": now + CONFIRM_SECONDS}
    return {**plan, "confirmation": code, "expires_seconds": CONFIRM_SECONDS}


def _audit(entry):
    path = Path(_env("AXON_AUDIT_LOG") or ROOT / "axon-actions-audit.jsonl")
    line = json.dumps({"time": datetime.now(timezone.utc).isoformat(timespec="seconds"), **entry}) + "\n"
    descriptor = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(descriptor, line.encode())
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _run_note(params, operator, request_id):
    _query(f"INSERT INTO {params['table']} (note_id, feedback_id, status, note, operator, trino_user, created_at) "
           "VALUES (?, ?, ?, ?, ?, ?, current_timestamp)",
           [request_id, params["record"], params["status"], params["note"], operator, _env("TRINO_USER")])
    return "Trino accepted the note."


def _run_cde(params, operator, request_id):
    run = _call("cde", "POST", f"/jobs/{quote(params['job'], safe='')}/run", {})["id"]
    return f"CDE created run {run}. Check its outcome in Data Engineering."


def _run_airflow(params, operator, request_id):
    body = {"dag_run_id": f"axon_banking__{request_id}"}
    if _env(ACTIONS["airflow"]["url"]).rstrip("/").endswith("/api/v2"):
        body["logical_date"] = None
    run = _call("airflow", "POST", f"/dags/{quote(params['dag'], safe='')}/dagRuns", body)
    return f"Airflow created DAG run {run['dag_run_id']} ({run.get('state', 'state not reported')}). Check its outcome in Airflow."


def _run_dataflow(params, operator, request_id):
    group, state = params["group"], params["state"]
    result = _call("dataflow", "PUT", f"/flow/process-groups/{quote(group, safe='')}", {"id": group, "state": state})
    if result["state"] != state:
        raise ValueError("Unexpected DataFlow response")
    return f"DataFlow accepted the {state.lower()} request. Components change state asynchronously; check the flow."


RUNNERS = {"note": _run_note, "cde": _run_cde, "airflow": _run_airflow, "dataflow": _run_dataflow}


def _failure(exc):
    """Say "rejected" only when the service definitely did not act."""
    if isinstance(exc, HTTPError) and 300 <= exc.code < 500 and exc.code != 408:
        return "rejected", f"The service rejected the request (HTTP {exc.code}). Nothing was started or changed."
    if isinstance(exc, trino.exceptions.TrinoUserError):
        return "rejected", "Trino rejected the insert; check the table definition and INSERT permission. No note was added."
    return "unknown", ("No confirmation was received. The action may or may not have happened; "
                       "check the target service before trying again.")


def execute(params):
    operator = str(params.get("operator", "")).strip()
    if not 2 <= len(operator) <= 60:
        raise ActionError(400, "Enter your name (2 to 60 characters) for the audit log.")
    with _lock:
        # Removed before running, so a repeated click or replay cannot run it twice.
        pending = _pending.pop(str(params.get("confirmation", "")), None)
    if not pending or pending["expires"] < time.monotonic():
        raise ActionError(409, "This confirmation expired or was already used. Review the action again.")
    action = pending["action"]
    _ready(action)
    request_id = uuid.uuid4().hex
    entry = {"request_id": request_id, "action": action, "target": pending["target"], "params": pending["params"],
             "operator_self_declared": operator}
    try:
        _audit({**entry, "event": "attempt"})
    except OSError as exc:
        LOG.exception("Audit log unavailable")
        raise ActionError(500, "The audit log could not be written, so nothing was sent.") from exc
    try:
        outcome, message = "accepted", RUNNERS[action](pending["params"], operator, request_id)
    except Exception as exc:
        LOG.warning("Action %s failed (%s)", action, request_id, exc_info=True)
        outcome, message = _failure(exc)
    try:
        _audit({**entry, "event": outcome, "message": message})
    except OSError:
        LOG.exception("Audit outcome not recorded for %s", request_id)
        message += " Warning: the outcome could not be added to the audit log."
    return {"outcome": outcome, "message": message, "request_id": request_id}
