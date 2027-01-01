"""Explicit, read-only AWC integration checks for the Banking Analytics workspace."""

import logging
import os
import re
import ssl
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPSHandler, Request, build_opener

import auth
import awc_resources
import workflows

LOG = logging.getLogger("axon-workbench")
SIGN_IN_PATH = re.compile(r"sso|login|signin|oauth|saml", re.IGNORECASE)

# An endpoint proves only that the configured URL responded; it does not verify
# an engine identity, deployment, workload or integration.
SERVICES = (
    ("dataflow", "DataFlow (NiFi)", "Moves generated data into object storage.", "CDF/", "AWC_STATUS_DATAFLOW_URL"),
    ("messaging", "Streams Messaging (Kafka)", "The DataFlow export also publishes transaction and call-center records to Kafka topics; this app's queries do not read them.", "CDF/", "AWC_STATUS_MESSAGING_URL"),
    ("storage", "Object storage (S3 or COS/Ozone)", "Stores the generated banking data.", "CDF/, CLE/", "AWC_STATUS_STORAGE_URL"),
    ("glue", "AWS Glue Data Catalog", "External metastore describing databases and tables.", "CLE/", "AWC_STATUS_GLUE_URL"),
    ("lakehouse", "Lakehouse Engine (Trino)", "Queries banking tables for this app and dashboards.", "CLE/", None),
    ("explorer", "Data Explorer", "Creates tables and supports SQL exploration.", "CLE/", "AWC_STATUS_EXPLORER_URL"),
    ("engineering", "Data Engineering (Spark)", "Runs the call-center summary job.", "CDE/", "AWC_STATUS_ENGINEERING_URL"),
    ("orchestrator", "Workflow Orchestrator (Airflow)", "Schedules the Spark summary job.", "CWO/", "AWC_STATUS_ORCHESTRATOR_URL"),
    ("visualization", "Data Visualization", "Hosts the separate dashboard and AI Visual.", "CDV/", "AWC_STATUS_VISUALIZATION_URL"),
    ("registry", "AI Registry", "Registers the model used by the dashboard's AI Visual.", "CAI/", "AWC_STATUS_REGISTRY_URL"),
    ("inference", "AI Inference", "Serves the Qwen2.5-7B model for the dashboard's AI Visual.", "CAI/", "AWC_STATUS_INFERENCE_URL"),
    ("ranger", "Unified Data Fabric (Apache Ranger)", "Apache Ranger provides access policies for connected services as part of the Unified Data Fabric blueprint.", "README.md", "AWC_STATUS_RANGER_URL"),
    ("generator", "Project Axon generator (external app)", "Serves synthetic banking records for the blueprint ingestion pipeline.", "README.md", None),
    ("app", "Banking Analytics (local app)", "Serves this interface and queries Trino on the browser's behalf.", "axon-banking-workbench/", None),
    ("identity", "AWC token API / direct JWT", "Authenticates the app's Trino connection; direct JWT is an alternative to access-key exchange.", "axon-banking-workbench/auth.py", None),
    ("iam", "AWS IAM (external)", "Controls the AWS identities and permissions used for storage and catalog access.", "README.md, CDE/", None),
    ("console", "AWC console (engine deployments)", "Lists the engines deployed in this AWC environment and the status the console reports for each.", "axon-banking-workbench/awc_resources.py", None),
)

SERVICE_ACTIONS = {
    "console": "Compare each reported status with the console, and confirm any failed engine with the platform administrator.",
    "dataflow": "Confirm the approved flow is running and generated records reach the intended storage prefix.",
    "messaging": "If the flow's Kafka branches are in use, confirm the topics exist, receive records and have the intended access policy.",
    "storage": "Check the target bucket or COS prefix, its access policy and whether expected files are arriving.",
    "glue": "Check the intended catalog, database, tables and partitions, and the Lakehouse identity's metadata access.",
    "lakehouse": "Run the five workflows and related-record queries as the configured user; one customer-table read does not check every table.",
    "explorer": "Confirm the authorized user can open Data Explorer and run the intended read-only SQL.",
    "engineering": "If using the optional summary, verify the Spark job, its permissions and its output.",
    "orchestrator": "If using scheduling, verify the DAG and an authorized invocation of the Spark job.",
    "visualization": "If using the separate dashboard, verify its Trino connection, dataset permissions and dashboard.",
    "registry": "If using the optional AI Visual, confirm the intended model is registered and accessible to the deployment.",
    "inference": "If using the optional AI Visual, verify the model deployment and an authorized request from Data Visualization.",
    "ranger": "Ask the platform administrator to review applicable Trino and other service policies, including any denies.",
    "generator": "If using the blueprint generator, start it and confirm DataFlow can reach its configured endpoints.",
    "app": "For a live view, configure the local server's Trino connection and authentication, then select Live Trino.",
    "identity": "Confirm the configured access-key exchange or direct JWT works for the Trino identity; protect credentials.",
    "iam": "Ask the AWS administrator to check the relevant storage and Glue permissions for the service identities.",
}


def _action(service, status, sample):
    service_id, _, _, _, setting = service
    verify = SERVICE_ACTIONS[service_id]
    if sample:
        if service_id == "lakehouse":
            return f"To check live services, configure Live Trino, select it and refresh connections. {verify}"
        if setting:
            return (f"To check this endpoint, configure {setting} if needed, restart the server, select Live Trino "
                    f"and refresh connections. {verify}")
        return f"No separate check is available in this app. {verify}"
    if status == "Sign-in required":
        return f"Open the service in your browser, sign in and check it there. {verify}"
    if service_id == "lakehouse" and status in ("Not configured", "Blocked"):
        return ("Check TRINO_HOST, TRINO_USER and the selected authentication mode and credentials; "
                "confirm network, TLS and customer-table read permission, then restart if configuration changed and refresh. " + verify)
    if service_id == "console" and status != "Resources listed":
        return f"Set AWC_CONSOLE_URL and working AWC authentication, then restart and refresh. {verify}"
    if service_id in awc_resources.APIS and status in ("Not configured", "Blocked"):
        resource_setting = awc_resources.APIS[service_id][0]
        prefix = resource_setting.removesuffix("_URL")
        how = (f"set {resource_setting} to the approved HTTPS API base and {prefix}_TOKEN to a read-only token")
        if service_id == "messaging":
            how = f"set AWC_KAFKA_BOOTSTRAP to the cluster's SASL_SSL host:port (uses the app's AWC token), or {how} for a Kafka REST proxy"
        elif service_id == "ranger":
            how = (f"set {resource_setting} to the Ranger base URL with {prefix}_USER and {prefix}_PASSWORD "
                   f"(or {prefix}_TOKEN) for a read-only account")
        return (f"To list live resources, {how}, restart, then refresh. "
                f"For a reachability check only, use {setting} and optional {setting.removesuffix('_URL')}_TOKEN. {verify}")
    if setting and status in ("Not configured", "Blocked"):
        token_setting = setting.removesuffix("_URL") + "_TOKEN"
        return (f"If a check is needed, configure or review {setting} as an approved HTTPS GET endpoint "
                f"and optional {token_setting}; check network, TLS and server logs. Restart after configuration changes, then refresh. {verify}")
    return verify


def _result(service, status, detail, checked_at=None, *, sample=False, resources=()):
    service_id, name, role, asset, _ = service
    return {"id": service_id, "name": name, "role": role, "asset": asset,
            "status": status, "detail": detail, "checked_at": checked_at, "resources": list(resources),
            "endpoint_url": _service_origin(service), "action": _action(service, status, sample)}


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


def _rejects_token(opener, url):
    """Control request: a 2xx only proves sign-in if the same address refuses a bogus token."""
    try:
        with opener.open(Request(url, headers={"Accept": "*/*", "Authorization": "Bearer invalid-token-control"}), timeout=5):
            return False
    except HTTPError as exc:
        try:
            target = urlsplit((exc.headers or {}).get("Location", ""))
            return exc.code in (401, 403) or (300 <= exc.code < 400 and bool(SIGN_IN_PATH.search(target.path)))
        finally:
            exc.close()
    except (URLError, TimeoutError, OSError, ValueError):
        return False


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
        # Same opt-in as the resource listings: "awc" sends the app's own AWC token to this address.
        if token == "awc":
            token = auth.access_token()
        if token:
            headers["Authorization"] = f"Bearer {token}"
        # Follow a few same-host redirects (e.g. "/" to the app's home page) so the token never leaves the configured host.
        for hop in range(4):
            try:
                with opener.open(Request(url, headers=headers), timeout=5) as response:
                    if not 200 <= response.status < 300:
                        return _result(service, "Blocked", f"Check URL returned HTTP {response.status}.", checked_at)
                break
            except HTTPError as exc:
                location = (exc.headers or {}).get("Location", "")
                target = urlsplit(urljoin(url, location))
                if (hop == 3 or exc.code not in (301, 302, 303, 307, 308) or not location
                        or (target.scheme, target.netloc) != (parsed.scheme, parsed.netloc)
                        or SIGN_IN_PATH.search(target.path)):
                    raise
                exc.close()
                url = target.geturl()
        if token and _rejects_token(opener, url):
            return _result(service, "Token accepted", "The service answered the configured bearer token with HTTP 2xx and refused an invalid "
                           "one, so sign-in works. Queries, dashboards and flows were not run.", checked_at)
        auth_label = "HTTP response with bearer token" if token else "Unauthenticated HTTP response"
        return _result(service, "Reachable", f"{auth_label} only; token acceptance, service identity and workload are not verified.", checked_at)
    except HTTPError as exc:
        try:
            target = urlsplit((exc.headers or {}).get("Location", ""))
            redirect = exc.code in (301, 302, 303, 307, 308)
            if redirect and SIGN_IN_PATH.search(target.path):
                return _result(service, "Sign-in required", f"Check URL redirected to single sign-on (HTTP {exc.code}); "
                               "the service was not checked.", checked_at)
            # Path only: host, query and ";" parameters can carry session data.
            where = f" to path {target.path.split(';')[0][:60] or '/'}" if redirect else ""
            return _result(service, "Blocked", f"Check URL returned HTTP {exc.code}{where}; authentication or another endpoint may be required.", checked_at)
        finally:
            exc.close()
    except (URLError, TimeoutError, OSError, ValueError, RuntimeError):
        LOG.warning("AWC status check failed for %s", service[0], exc_info=True)
        return _result(service, "Blocked", "Endpoint, network or TLS check failed; see server logs.", checked_at)


def _trino_configured():
    mode = os.environ.get("AXON_AUTH_MODE", "access_key").lower()
    required = {"jwt": ("TRINO_TOKEN",), "access_key": ("AWC_CONSOLE_URL", "AWC_CLIENT_ID", "AWC_CLIENT_SECRET")}.get(mode)
    return required is not None and all(os.environ.get(name) for name in ("TRINO_HOST", "TRINO_USER", *required))


def _check_lakehouse(service):
    mode = os.environ.get("AXON_AUTH_MODE", "access_key").lower()
    if mode not in ("jwt", "access_key"):
        return _result(service, "Blocked", "AXON_AUTH_MODE must be access_key or jwt.")
    if not _trino_configured():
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


TRINO_CHECKS = {"glue": awc_resources.catalog_listing, "storage": awc_resources.storage_evidence}


def _check_resources(service):
    """Prefer evidence that names real resources; None falls back to the generic URL check."""
    found = awc_resources.api_listing(service[0])
    if found is None and service[0] in TRINO_CHECKS and _trino_configured():
        found = TRINO_CHECKS[service[0]]()
    if found is None:
        return None
    status, detail, items = found
    return _result(service, status, detail, _timestamp(), resources=items)


def _with_assets(source, results):
    assets = awc_resources.repository_assets()
    for result in results:
        result["assets"] = assets.get(result["id"], [])
    return {"source": source, "console_url": _origin(os.environ.get("AWC_CONSOLE_URL", "")), "services": results}


def statuses(source):
    if source == "sample":
        return _with_assets(source, [
            _result(service, "Not checked by app", "Sample mode does not check live services.", sample=True) for service in SERVICES
        ])
    if source != "trino":
        raise ValueError("Data source must be trino or sample")
    def check(service):
        found = _check_resources(service)
        if found:
            return found
        if service[0] == "lakehouse":
            return _check_lakehouse(service)
        if service[0] == "app":
            return _result(service, "Verified", "This local server answered the request you just made.", _timestamp())
        if service[4] is None:
            return _result(service, "Not checked by app", "Listed as a dependency; no separate status check is performed.")
        return _check_url(service)

    with ThreadPoolExecutor(max_workers=len(SERVICES)) as pool:
        futures = [pool.submit(check, service) for service in SERVICES]
        results = [future.result() for future in futures]
    by_id = {result["id"]: result for result in results}
    if by_id.get("lakehouse", {}).get("status") == "Verified":
        mode = "direct JWT" if os.environ.get("AXON_AUTH_MODE", "").lower() == "jwt" else "access-key token exchange"
        by_id["identity"].update(status="Verified", checked_at=by_id["lakehouse"]["checked_at"],
                                 detail=f"Trino accepted the {mode} sign-in for the customer-table read.")
    return _with_assets(source, results)
