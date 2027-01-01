"""Read-only details of the resources behind each AWC integration.

Live listings come from Trino or from an administrator-approved GET API.
Repository assets are parsed from this checkout and say nothing about deployment.
"""

import base64
import json
import logging
import os
import re
import ssl
from pathlib import Path
from urllib.parse import quote, urlsplit
from urllib.request import HTTPSHandler, Request, build_opener

import auth
import workflows

LOG = logging.getLogger("axon-workbench")
REPOSITORY = Path(__file__).resolve().parent.parent
ITEM_LIMIT = 100
BODY_LIMIT = 2_000_000
STORAGE_SCHEMES = ("s3", "s3a", "s3n", "ofs", "o3fs", "cos", "cosn")


def _item(name, detail=""):
    return {"name": str(name)[:160], "detail": str(detail)[:300]}


def _get_json(url, token, body=None, basic=None, query=""):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password
            or parsed.query or parsed.fragment):
        raise ValueError("Resource URL must be HTTPS without credentials, query or fragment")
    context = ssl.create_default_context(cafile=os.environ.get("AWC_CA_BUNDLE") or None)
    opener = build_opener(HTTPSHandler(context=context), auth.NoRedirect())
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    elif basic:
        headers["Authorization"] = "Basic " + base64.b64encode(":".join(basic).encode()).decode()
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    with opener.open(Request(f"{url}?{query}" if query else url, data=data, headers=headers), timeout=10) as response:
        status, kind = response.status, response.headers.get_content_type()
        body = response.read(BODY_LIMIT + 1)
    if len(body) > BODY_LIMIT:
        raise ValueError("Resource response too large")
    try:
        return json.loads(body)
    except ValueError:
        # Log what came back, never the body: it can be a login page or contain data.
        raise ValueError(f"Resource API returned HTTP {status} {kind}, {len(body)} bytes, not JSON") from None


def _nifi(base, token):
    def groups(group_id):
        payload = _get_json(f"{base}/flow/process-groups/{quote(group_id, safe='')}", token)
        return payload["processGroupFlow"]["flow"]["processGroups"]

    found = groups("root")
    # A blueprint import wraps every flow in one group; open it to show the flows.
    if len(found) == 1:
        found = groups(found[0]["component"]["id"]) or found
    items = [_item(group["component"]["name"],
                   " · ".join(f"{int(group.get(f'{state}Count', 0))} {state}" for state in ("running", "stopped", "invalid"))
                   + " processors") for group in found]
    return items, len(items)


def _cde(base, token):
    payload = _get_json(f"{base}/jobs", token)
    items = [_item(job["name"], f"{job.get('type', 'unknown')} job") for job in payload["jobs"]]
    return items, max(int((payload.get("meta") or {}).get("count") or 0), len(items))


def _airflow(base, token):
    payload = _get_json(f"{base}/dags", token)
    items = [_item(dag["dag_id"], "Paused" if dag["is_paused"] else "Not paused") for dag in payload["dags"]]
    return items, max(int(payload.get("total_entries") or 0), len(items))


def _kafka(base, token):
    names = _get_json(f"{base}/topics", token)
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        raise ValueError("Expected a list of topic names")
    # Names starting with "_" are Kafka's internal topics.
    items = [_item(name) for name in sorted(names) if not name.startswith("_")]
    return items, len(items)


def _kafka_native(bootstrap, _token):
    """List topics over the Kafka protocol, authenticating with the same AWC token as Trino."""
    servers = [server.strip() for server in bootstrap.split(",") if server.strip()]
    if not all(re.fullmatch(r"[A-Za-z0-9.-]+:[0-9]{1,5}", server) for server in servers):
        raise ValueError("AWC_KAFKA_BOOTSTRAP must be host:port[,host:port]")
    from kafka.admin import KafkaAdminClient
    from kafka.net.sasl.oauth import AbstractTokenProvider

    class Provider(AbstractTokenProvider):
        def token(self):
            return auth.access_token()

    client = KafkaAdminClient(
        bootstrap_servers=servers, security_protocol="SASL_SSL", sasl_mechanism="OAUTHBEARER",
        sasl_oauth_token_provider=Provider(), ssl_cafile=os.environ.get("AWC_CA_BUNDLE") or None,
        bootstrap_timeout_ms=10000, request_timeout_ms=10000)
    try:
        names = client.list_topics()
    finally:
        client.close()
    items = [_item(name) for name in sorted(names) if not name.startswith("_")]
    return items, len(items)


def _registry(base, token):
    payload = _get_json(f"{base}/api/v2/models", token)
    items = [_item(model["name"], model.get("description") or "Registered model") for model in payload.get("models") or []]
    # The API pages its results and does not report a total.
    return items, None if payload.get("next_page_token") else len(items)


def _inference(base, token):
    namespace = os.environ.get("AWC_RESOURCES_INFERENCE_NAMESPACE", "").strip() or "serving-default"
    # listEndpoints is a documented read that is sent as a POST.
    payload = _get_json(f"{base}/api/v1alpha1/listEndpoints", token, body={"namespace": namespace})
    items = [_item(endpoint["name"], f"State reported: {endpoint.get('state') or 'none'} · {namespace}")
             for endpoint in payload["endpoints"]]
    return items, len(items)


def _ranger(base, token):
    user = os.environ.get("AWC_RESOURCES_RANGER_USER", "")
    password = os.environ.get("AWC_RESOURCES_RANGER_PASSWORD", "")
    policies = _get_json(f"{base}/service/public/v2/api/policy", token,
                         basic=(user, password) if user and password else None)
    # Only names are shown; resources, users and permissions in the policies are discarded.
    items = [_item(policy["name"], f"{policy.get('service', 'unknown')} · "
                   f"{'enabled' if policy.get('isEnabled') else 'disabled'}") for policy in policies]
    return items, len(items)


def _host(url):
    parsed = urlsplit(str(url))
    return f"{parsed.scheme}://{parsed.hostname}" if parsed.scheme == "https" and parsed.hostname else ""


def _console(base, _token):
    """List engine deployments from the AWC console with the app's own AWC token."""
    engines = _get_json(f"{base}/api/v1/console/engine-deployments", auth.access_token(), query="limit=100")["data"]
    items = []
    for engine in engines:
        hosts = dict.fromkeys(filter(None, (_host(point.get("url")) for point in engine.get("endpoints") or [])))
        items.append(_item(engine["engine_deployment_id"], " · ".join(
            [str(engine.get("engine_type", "unknown")), f"console status: {engine.get('status', 'none')}", *hosts])))
    return items, None if len(items) >= ITEM_LIMIT else len(items)


APIS = {
    "console": ("AWC_CONSOLE_URL", "engine deployment(s)", _console),
    "dataflow": ("AWC_RESOURCES_DATAFLOW_URL", "NiFi process group(s)", _nifi),
    "messaging": ("AWC_RESOURCES_MESSAGING_URL", "Kafka topic(s)", _kafka),
    "engineering": ("AWC_RESOURCES_ENGINEERING_URL", "CDE job definition(s)", _cde),
    "orchestrator": ("AWC_RESOURCES_ORCHESTRATOR_URL", "Airflow DAG(s)", _airflow),
    "registry": ("AWC_RESOURCES_REGISTRY_URL", "registered model(s)", _registry),
    "inference": ("AWC_RESOURCES_INFERENCE_URL", "model endpoint(s)", _inference),
    "ranger": ("AWC_RESOURCES_RANGER_URL", "Ranger policy name(s)", _ranger),
}


def api_listing(service_id):
    """Return (status, detail, items), or None when no resource API is configured."""
    if service_id not in APIS:
        return None
    setting, label, reader = APIS[service_id]
    if service_id == "messaging" and os.environ.get("AWC_KAFKA_BOOTSTRAP", "").strip():
        setting, reader = "AWC_KAFKA_BOOTSTRAP", _kafka_native
    base = os.environ.get(setting, "").strip().rstrip("/")
    if not base:
        return None
    try:
        token = os.environ.get(setting.removesuffix("_URL") + "_TOKEN")
        # Opt-in per service: "awc" sends the app's own AWC token to this configured address.
        items, total = reader(base, auth.access_token() if token == "awc" else token)
    except Exception:
        LOG.warning("AWC resource listing failed for %s", service_id, exc_info=True)
        return ("Blocked", f"{setting} did not return the expected listing; check the address, credentials, "
                "permissions, network and TLS in the server logs.", [])
    shown = items[:ITEM_LIMIT]
    if total is None:
        count = f"the first {len(shown)}; more are available"
    else:
        count = f"showing {len(shown)} of {total}" if total > len(shown) else str(total)
    return ("Resources listed", f"Live API returned {label}: {count}. Run outcomes and service health were not checked.", shown)


def _rows(sql):
    connection = workflows.connection()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            return cursor.fetchall()
        finally:
            cursor.close()
    finally:
        connection.close()


def catalog_listing():
    try:
        rows = _rows("SELECT table_schema, table_name FROM glue.information_schema.tables "
                     f"WHERE table_schema <> 'information_schema' ORDER BY 1, 2 LIMIT {ITEM_LIMIT + 1}")
    except Exception:
        LOG.warning("Catalog listing failed", exc_info=True)
        return "Blocked", "Trino could not list the glue catalog; check connection, permissions and server logs.", []
    if not rows:
        return "Blocked", "The glue catalog listing returned no tables visible to this user.", []
    schemas = {}
    for schema, table in rows[:ITEM_LIMIT]:
        schemas.setdefault(schema, []).append(table)
    count = f"the first {ITEM_LIMIT}" if len(rows) > ITEM_LIMIT else str(len(rows))
    return ("Verified", f"Trino listed {count} table(s) visible to this user in its glue catalog. Table contents were not checked.",
            [_item(schema, ", ".join(tables)) for schema, tables in schemas.items()])


def storage_evidence():
    """Return None when the customer table has no data file to identify."""
    try:
        rows = _rows('SELECT "$path" FROM glue.core_banking_db.customer LIMIT 1')
    except Exception:
        LOG.warning("Storage evidence query failed", exc_info=True)
        return "Blocked", "Trino could not identify a customer data file; check permissions, table type and server logs.", []
    scheme = urlsplit(str(rows[0][0])).scheme if rows else ""
    if scheme not in STORAGE_SCHEMES:
        return None
    return ("Verified", f"Trino read a customer-table data file through {scheme}://. Other folders, writes and ingestion were not checked.",
            [_item("glue.core_banking_db.customer", f"Backed by {scheme}:// object storage")])


def _read(relative):
    try:
        return (REPOSITORY / relative).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return ""


def _asset(name, detail, source):
    return {**_item(name, detail), "source": source}


def _flows():
    source = "CDF/Project-axon-banking.json"
    try:
        groups = json.loads(_read(source))["flowContents"]["processGroups"]
        return [_asset(group["name"], ", ".join(child["name"] for child in group.get("processGroups", [])), source)
                for group in groups]
    except (ValueError, KeyError, TypeError):
        return []


def _topics():
    source = "CDF/Project-axon-banking.json"

    def walk(group):
        for processor in group.get("processors", []):
            topic = processor.get("properties", {}).get("topic")
            if "PublishKafka" in processor.get("type", "") and topic:
                yield _asset(topic, f"Published by the {group.get('name', 'unnamed')} flow", source)
        for child in group.get("processGroups", []):
            yield from walk(child)

    try:
        return list(walk(json.loads(_read(source))["flowContents"]))
    except (ValueError, KeyError, TypeError, AttributeError):
        return []


def _jobs():
    found = []
    for path in sorted((REPOSITORY / "CDE").glob("*.py")):
        source = f"CDE/{path.name}"
        app = re.search(r'appName\("([^"]+)"\)', _read(source))
        found.append(_asset(path.stem, f"Spark application {app.group(1)}" if app else "Python script", source))
    return found


def _dags():
    source = "CWO/Dag_job_glue.py"
    code = _read(source)
    dag = re.search(r'^DAG_ID\s*=\s*"([^"]+)"', code, re.M)
    if not dag:
        return []
    tasks = ", ".join(re.findall(r'task_id="([^"]+)"', code))
    schedule = re.search(r'schedule="([^"]+)"', code)
    return [_asset(dag.group(1), f"Schedule {schedule.group(1) if schedule else 'not set'} · tasks: {tasks}", source)]


def _tables():
    source = "CLE/glue_catalog_database_setup.sql"
    schemas = {}
    for schema, table in re.findall(r"^CREATE TABLE (?:IF NOT EXISTS )?glue\.(\w+)\.\"?(\w+)", _read(source), re.M):
        schemas.setdefault(schema, []).append(table)
    return [_asset(schema, ", ".join(tables), source) for schema, tables in schemas.items()]


def _files(folder, pattern, detail):
    return [_asset(path.name, detail, f"{folder}/{path.name}") for path in sorted((REPOSITORY / folder).glob(pattern))]


def repository_assets():
    return {
        "dataflow": _flows(),
        "messaging": _topics(),
        "glue": _tables(),
        "engineering": _jobs(),
        "orchestrator": _dags(),
        "visualization": _files("CDV", "*.json", "Dashboard export"),
        "inference": _files("CAI", "*.txt", "Model serving arguments"),
    }
