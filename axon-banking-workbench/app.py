"""Banking Analytics: a local app for Project Axon's AWC banking data, read-only unless actions are enabled."""

import json
import logging
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from dotenv import load_dotenv

import workflows
import awc_actions
import awc_status

ROOT = Path(__file__).resolve().parent
LOG = logging.getLogger("axon-workbench")


def load_config():
    load_dotenv(ROOT / ".env", override=False)


def index_html():
    source = workflows.data_source({})
    return ((ROOT / "index.html").read_bytes()
            .replace(b"__AXON_SOURCE__", source.encode("ascii"))
            .replace(b"__AXON_TRINO_SELECTED__", str(source == "trino").lower().encode("ascii"))
            .replace(b"__AXON_SAMPLE_SELECTED__", str(source == "sample").lower().encode("ascii")))


# The queries are fixed and read-only; the application never accepts SQL from a browser.
QUERIES = {
    "feedback": """
        SELECT f.feedback_id, f.branch_id, b.branch_name, f.customer_id,
               f.feedback_type, f.feedback_rating, f.feedback_status,
               f.feedback_comment, f.feedback_date
        FROM glue.core_banking_db.feedback f
        LEFT JOIN glue.branch_management_db.branches b ON f.branch_id = b.branch_id
        ORDER BY f.feedback_date DESC LIMIT 250
    """,
    "calls": """
        SELECT interactionid, customerid, calltype, duration, interactiondate,
               issueresolved, satisfactionrating
        FROM glue.callcenter_data_s3.callcenter_interaction
        ORDER BY interactiondate DESC LIMIT 250
    """,
    "campaigns": """
        SELECT d.campaignid, d.campaignname, d.channel, d.status, d.startdate, d.enddate,
               d.budget, d.seasonid, s.seasonname, s.salesvolume, s.revenuegenerated,
               s.customerretentionrate
        FROM glue.campaign_details.campaign_details d
        INNER JOIN glue.campaign_details.sales_seasonality s ON d.seasonid = s.seasonid
        ORDER BY d.startdate DESC LIMIT 250
    """,
}

SAMPLE = {
    "feedback": [
        {"feedback_id": 1041, "branch_id": 12, "branch_name": "Harbor Point", "customer_id": 1008, "feedback_type": "Service", "feedback_rating": 2, "feedback_status": "Open", "feedback_comment": "I had to visit twice to update my account details.", "feedback_date": "2026-11-18"},
        {"feedback_id": 1040, "branch_id": 8, "branch_name": "Westlake", "customer_id": 1024, "feedback_type": "Wait time", "feedback_rating": 3, "feedback_status": "In progress", "feedback_comment": "I would like an update on my request.", "feedback_date": "2026-11-17"},
        {"feedback_id": 1039, "branch_id": 12, "branch_name": "Harbor Point", "customer_id": 1008, "feedback_type": "Card request", "feedback_rating": 3, "feedback_status": "In progress", "feedback_comment": "Sample service request: please follow up on a replacement debit card.", "feedback_date": "2026-11-16"},
        {"feedback_id": 1038, "branch_id": 12, "branch_name": "Harbor Point", "customer_id": 1008, "feedback_type": "Payment query", "feedback_rating": 4, "feedback_status": "Resolved", "feedback_comment": "Sample service request: a branch associate explained a pending payment.", "feedback_date": "2026-11-15"},
        {"feedback_id": 1037, "branch_id": 12, "branch_name": "Harbor Point", "customer_id": 1008, "feedback_type": "Account update", "feedback_rating": 5, "feedback_status": "Resolved", "feedback_comment": "Sample service request: contact details were updated after identity verification.", "feedback_date": "2026-11-14"},
    ],
    "calls": [
        {"interactionid": 2801, "customerid": 1008, "calltype": "Account inquiry", "duration": 420, "interactiondate": "2026-11-19", "issueresolved": "No", "satisfactionrating": 2},
        {"interactionid": 2800, "customerid": 1024, "calltype": "Service inquiry", "duration": 310, "interactiondate": "2026-11-17", "issueresolved": "Yes", "satisfactionrating": 4},
    ],
    "campaigns": [
        {"campaignid": 21, "campaignname": "Everyday savings", "channel": "Bank Website", "status": "Active", "startdate": "2026-11-01", "enddate": "2026-12-31", "budget": 12000, "seasonid": 4, "seasonname": "Winter", "salesvolume": 400, "revenuegenerated": 26000, "customerretentionrate": 0.8},
        {"campaignid": 19, "campaignname": "Home loan outreach", "channel": "Email", "status": "Completed", "startdate": "2026-09-01", "enddate": "2026-10-31", "budget": 18000, "seasonid": 3, "seasonname": "Autumn", "salesvolume": 200, "revenuegenerated": 48000, "customerretentionrate": 0.75},
    ],
}


def load_data():
    mode = os.environ.get("AXON_DATA_SOURCE", "trino").lower()
    if mode == "sample":
        return {"source": "sample", **SAMPLE}
    if mode != "trino":
        raise ValueError("AXON_DATA_SOURCE must be trino or sample")
    connection = workflows.connection()
    try:
        result = {"source": "trino"}
        cursor = connection.cursor()
        try:
            for name, query in QUERIES.items():
                cursor.execute(query)
                columns = [column[0].lower() for column in cursor.description]
                result[name] = [dict(zip(columns, row)) for row in cursor.fetchall()]
        finally:
            cursor.close()
        return result
    finally:
        connection.close()


class Handler(BaseHTTPRequestHandler):
    def local_host(self):
        """Reject other machines and DNS-rebinding host names."""
        port = self.server.server_address[1]
        return (self.client_address[0] == "127.0.0.1"
                and self.headers.get("Host") in (f"127.0.0.1:{port}", f"localhost:{port}"))

    def do_POST(self):
        path = urlsplit(self.path).path
        handlers = {"/api/actions/preview": awc_actions.preview, "/api/actions/execute": awc_actions.execute}
        if path not in handlers:
            self.send_error(404)
            return
        try:
            # A custom header and exact Origin keep other web pages from driving actions.
            if not (self.local_host() and self.headers.get("Origin") == f"http://{self.headers.get('Host')}"
                    and self.headers.get("X-Axon-Action") == "1"
                    and self.headers.get_content_type() == "application/json"):
                raise awc_actions.ActionError(403, "Actions are accepted only from this app in a local browser.")
            awc_actions.check_key(self.headers.get("X-Axon-Operator-Key", ""))
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 4096:
                raise awc_actions.ActionError(413, "Request body missing or too large.")
            params = json.loads(self.rfile.read(length))
            if not isinstance(params, dict) or not all(isinstance(value, str) for value in params.values()):
                raise ValueError("Expected an object of text fields")
            self.send_json(200, handlers[path](params))
        except awc_actions.ActionError as exc:
            self.send_json(exc.status, {"error": str(exc)})
        except ValueError:
            self.send_json(400, {"error": "Invalid request."})
        except Exception:
            LOG.exception("Action request failed")
            self.send_json(500, {"error": "The request failed. Check server logs and the target before retrying."})

    def do_GET(self):
        request = urlsplit(self.path)
        if request.path == "/api/actions":
            if not self.local_host():
                self.send_json(403, {"error": "Actions are available only in a local browser."})
                return
            self.send_json(200, awc_actions.describe())
            return
        if request.path == "/api/awc-status":
            try:
                parsed = parse_qs(request.query, keep_blank_values=True, max_num_fields=1)
                if set(parsed) != {"source"} or len(parsed["source"]) != 1:
                    raise ValueError("Select exactly one data source")
                result = awc_status.statuses(parsed["source"][0])
                self.send_json(200, result)
            except ValueError as exc:
                self.send_json(400, {"error": str(exc)})
            except Exception:
                LOG.exception("Unable to check AWC services")
                self.send_json(503, {"error": "Service checks unavailable. Check server logs and retry."})
            return
        if request.path in ("/api/workflow", "/api/details"):
            try:
                parsed = parse_qs(request.query, keep_blank_values=True, max_num_fields=12)
                if any(len(values) != 1 for values in parsed.values()):
                    raise ValueError("Duplicate query parameter")
                params = {name: values[0] for name, values in parsed.items()}
                workflow = params.pop("workflow", "")
                if workflow not in workflows.WORKFLOWS:
                    raise ValueError("Unknown workflow")
                if request.path == "/api/workflow":
                    result = workflows.load_workflow(workflow, params)
                else:
                    result = workflows.load_details(workflow, params)
                self.send_json(200, result)
            except ValueError as exc:
                self.send_json(400, {"error": str(exc)})
            except Exception:
                LOG.exception("Unable to load workflow data")
                self.send_json(503, {"error": "Data unavailable. Check the server configuration and logs, then retry."})
            return
        if request.path == "/api/workbench":
            try:
                body = json.dumps(load_data(), default=str).encode()
            except Exception:
                LOG.exception("Unable to load Banking Analytics data")
                self.send_json(503, {"error": "Data unavailable. Check the server configuration and logs, then retry."})
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        assets = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
                  "/actions.js": ("actions.js", "text/javascript"), "/style.css": ("style.css", "text/css")}
        if request.path not in assets:
            self.send_error(404)
            return
        filename, content_type = assets[request.path]
        try:
            body = index_html() if request.path == "/" else (ROOT / filename).read_bytes()
        except ValueError:
            LOG.exception("Invalid data source configuration")
            self.send_error(500, "Invalid data source configuration")
            return
        self.send_response(200)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status, value):
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(json.dumps(value, default=str).encode())


if __name__ == "__main__":
    load_config()
    logging.basicConfig(level=logging.INFO)
    server = ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("PORT", "8080"))), Handler)
    LOG.info("Banking Analytics listening on http://127.0.0.1:%s", server.server_port)
    server.serve_forever()
