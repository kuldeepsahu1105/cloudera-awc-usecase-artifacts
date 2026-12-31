"""Explicit, read-only AWC integration checks for the Banking Analytics workspace."""

import logging
import os
import ssl
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, Request, build_opener

import auth
import workflows

LOG = logging.getLogger("axon-workbench")

# An endpoint proves only that the configured URL responded; it does not verify
# an engine identity, deployment, workload or integration.
SERVICES = (
    ("dataflow", "DataFlow (NiFi)", "Moves generated data into object storage.", "CDF/", "AWC_STATUS_DATAFLOW_URL"),
    ("storage", "Object storage (S3 or COS/Ozone)", "Stores the generated banking data.", "CDF/, CLE/", "AWC_STATUS_STORAGE_URL"),
    ("glue", "AWS Glue Data Catalog", "External metastore describing databases and tables.", "CLE/", "AWC_STATUS_GLUE_URL"),
    ("lakehouse", "Lakehouse Engine (Trino)", "Queries banking tables for this app and dashboards.", "CLE/", None),
    ("explorer", "Data Explorer", "Creates tables and supports SQL exploration.", "CLE/", "AWC_STATUS_EXPLORER_URL"),
    ("engineering", "Data Engineering (Spark)", "Runs the call-center summary job.", "CDE/", "AWC_STATUS_ENGINEERING_URL"),
    ("orchestrator", "Workflow Orchestrator (Airflow)", "Schedules the Spark summary job.", "CWO/", "AWC_STATUS_ORCHESTRATOR_URL"),
    ("visualization", "Data Visualization", "Hosts the separate dashboard and AI Visual.", "CDV/", "AWC_STATUS_VISUALIZATION_URL"),
    ("registry", "AI Registry", "Registers the model used by the dashboard's AI Visual.", "CAI/", "AWC_STATUS_REGISTRY_URL"),
    ("inference", "AI Inference", "Serves the Qwen2.5-7B model for the dashboard's AI Visual.", "CAI/", "AWC_STATUS_INFERENCE_URL"),
    ("ranger", "Apache Ranger", "Defines access policies for the connected services.", "README.md", "AWC_STATUS_RANGER_URL"),
    ("generator", "Project Axon generator (external app)", "Serves synthetic banking records for the blueprint ingestion pipeline.", "README.md", None),
    ("app", "Banking Analytics (local app)", "Serves this read-only interface and queries Trino on the browser's behalf.", "axon-banking-workbench/", None),
    ("identity", "AWC token API / direct JWT", "Authenticates the app's Trino connection; direct JWT is an alternative to access-key exchange.", "axon-banking-workbench/auth.py", None),
    ("iam", "AWS IAM (external)", "Controls the AWS identities and permissions used for storage and catalog access.", "README.md, CDE/", None),
)


def _result(service, status, detail, checked_at=None):
    service_id, name, role, asset, _ = service
    return {"id": service_id, "name": name, "role": role, "asset": asset,
            "status": status, "detail": detail, "checked_at": checked_at,
            "endpoint_url": _service_origin(service)}


def _origin(value):
    """Expose only a configured HTTPS origin, never paths, queries or credentials."""
    if not value or any(char.isspace() or char in "\\%<>\"'{}|^`" for char in value):
        return None
    try:
        parsed = urlsplit(value)
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password
                or parsed.query or parsed.fragment):
            return None
        if parsed.port is not None and not 1 <= parsed.port <= 65535:
            return None
    except ValueError:
        return None
    return f"https://{parsed.netloc}"


def _service_origin(service):
    if service[0] != "lakehouse":
        if service[4] is None:
            return None
        return _origin(os.environ.get(service[4], ""))
    host = os.environ.get("TRINO_HOST", "")
    port = os.environ.get("TRINO_PORT", "443")
    if not host or any(char in host for char in "/?#@") or not port.isascii() or not port.isdigit():
        return None
    return _origin(f"https://{host}:{port}")


def _timestamp():
    return datetime.now(timezone.utc).isoformat()


def _check_url(service):
    url = os.environ.get(service[4], "").strip()
    if not url:
        return _result(service, "Not configured", "No check URL configured; the service may still exist.")
    checked_at = _timestamp()
    try:
        parsed = urlsplit(url)
    except ValueError:
        return _result(service, "Blocked", "Invalid check URL; use an HTTPS URL without credentials, query or fragment.", checked_at)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password
            or parsed.query or parsed.fragment):
        return _result(service, "Blocked", "Check URL must be HTTPS without credentials, query or fragment.", checked_at)
    try:
        context = ssl.create_default_context(cafile=os.environ.get("AWC_CA_BUNDLE") or None)
        opener = build_opener(HTTPSHandler(context=context), auth.NoRedirect())
        token = os.environ.get(service[4].removesuffix("_URL") + "_TOKEN")
        headers = {"Accept": "*/*"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        with opener.open(Request(url, headers=headers), timeout=5) as response:
            if not 200 <= response.status < 300:
                return _result(service, "Blocked", f"Check URL returned HTTP {response.status}.", checked_at)
        auth_label = "HTTP response with bearer token" if token else "Unauthenticated HTTP response"
        return _result(service, "Reachable", f"{auth_label} only; token acceptance, service identity and workload are not verified.", checked_at)
    except HTTPError as exc:
        try:
            return _result(service, "Blocked", f"Check URL returned HTTP {exc.code}; authentication or another endpoint may be required.", checked_at)
        finally:
            exc.close()
    except (URLError, TimeoutError, OSError, ValueError):
        LOG.warning("AWC status check failed for %s", service[0], exc_info=True)
        return _result(service, "Blocked", "Endpoint, network or TLS check failed; see server logs.", checked_at)


def _check_lakehouse(service):
    mode = os.environ.get("AXON_AUTH_MODE", "access_key").lower()
    required = ("TRINO_HOST", "TRINO_USER", "TRINO_TOKEN") if mode == "jwt" else (
        "TRINO_HOST", "TRINO_USER", "AWC_CONSOLE_URL", "AWC_CLIENT_ID", "AWC_CLIENT_SECRET")
    if mode not in ("jwt", "access_key"):
        return _result(service, "Blocked", "AXON_AUTH_MODE must be access_key or jwt.")
    if any(not os.environ.get(name) for name in required):
        return _result(service, "Not configured", "Trino host, user or selected authentication configuration is missing.")
    checked_at = _timestamp()
    try:
        connection = workflows.connection()
        try:
            cursor = connection.cursor()
            try:
                cursor.execute("SELECT customer_id FROM glue.core_banking_db.customer LIMIT 1")
                cursor.fetchall()
            finally:
                cursor.close()
        finally:
            connection.close()
    except Exception:
        LOG.exception("Lakehouse status query failed")
        return _result(service, "Blocked", "Trino customer-table query failed; check connection, authentication, permissions and server logs.", checked_at)
    return _result(service, "Verified", "Authenticated read of the customer table succeeded; other tables and workloads were not checked.", checked_at)


def statuses(source):
    if source == "sample":
        return {"source": source, "console_url": _origin(os.environ.get("AWC_CONSOLE_URL", "")), "services": [
            _result(service, "Not checked by app", "Sample mode does not check live services.") for service in SERVICES
        ]}
    if source != "trino":
        raise ValueError("Data source must be trino or sample")
    def check(service):
        if service[0] == "lakehouse":
            return _check_lakehouse(service)
        if service[4] is None:
            return _result(service, "Not checked by app", "Listed as a dependency; no separate status check is performed.")
        return _check_url(service)

    with ThreadPoolExecutor(max_workers=len(SERVICES)) as pool:
        futures = [pool.submit(check, service) for service in SERVICES]
        results = [future.result() for future in futures]
    return {"source": source, "console_url": _origin(os.environ.get("AWC_CONSOLE_URL", "")), "services": results}
