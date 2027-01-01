import os
import json
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from html.parser import HTMLParser
from urllib.error import HTTPError
from unittest.mock import MagicMock, patch

import app
import auth
import awc_resources
import awc_status
import workflows


class AWCStatusTests(unittest.TestCase):
    def test_sample_never_checks_live_services_and_lists_all_blueprint_stages(self):
        with patch.object(awc_status, "_check_url") as url_check, patch.object(awc_status, "_check_lakehouse") as trino_check:
            data = awc_status.statuses("sample")
        self.assertTrue({"generator", "app", "identity", "iam", "dataflow", "storage", "glue", "lakehouse",
                         "explorer", "engineering", "orchestrator", "visualization", "registry", "inference",
                         "ranger"}.issubset({row["id"] for row in data["services"]}))
        self.assertEqual({row["status"] for row in data["services"]}, {"Not checked by app"})
        self.assertEqual({row["id"] for row in data["services"]}, {service[0] for service in awc_status.SERVICES})
        self.assertTrue(all(row["action"] for row in data["services"]))
        rows = {row["id"]: row for row in data["services"]}
        self.assertEqual(rows["ranger"]["name"], "Unified Data Fabric (Apache Ranger)")
        self.assertIn("AWC_STATUS_DATAFLOW_URL", rows["dataflow"]["action"])
        self.assertIn("No separate check", rows["generator"]["action"])
        self.assertNotIn("select Live Trino", rows["generator"]["action"])
        url_check.assert_not_called()
        trino_check.assert_not_called()
        with self.assertRaises(ValueError):
            awc_status.statuses("unknown")

    def test_unprobed_dependencies_are_not_reported_as_verified(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(awc_status, "_check_url") as url_check, \
                patch.object(awc_status, "_check_lakehouse") as trino_check:
            data = awc_status.statuses("trino")
        unprobed = [row for row in data["services"] if row["id"] in {"generator", "iam"}]
        self.assertEqual(len(unprobed), 2)
        self.assertEqual({row["status"] for row in unprobed}, {"Not checked by app"})
        self.assertTrue(all(row["endpoint_url"] is None for row in unprobed))
        self.assertEqual(url_check.call_count, 11)
        trino_check.assert_called_once()

    def test_resources_are_listed_from_apis_and_trino_without_inventing_items(self):
        payloads = {
            "https://n.test/nifi-api/flow/process-groups/root": {"processGroupFlow": {"flow": {"processGroups": [
                {"component": {"id": "a1", "name": "wrapper"}}]}}},
            "https://n.test/nifi-api/flow/process-groups/a1": {"processGroupFlow": {"flow": {"processGroups": [
                {"component": {"id": "b2", "name": "core-banking-flows"}, "runningCount": 2}]}}},
            "https://k.test/topics": ["call-center-logs", "__consumer_offsets"],
            "https://c.test/dex/api/v1/jobs": {"jobs": [{"name": "summary", "type": "spark"}], "meta": {"count": 30}},
            "https://a.test/api/v1/dags": {"dags": [{"dag_id": "daily", "is_paused": True}], "total_entries": 1},
        }
        env = {"AWC_RESOURCES_DATAFLOW_URL": "https://n.test/nifi-api/",
               "AWC_RESOURCES_MESSAGING_URL": "https://k.test",
               "AWC_RESOURCES_ENGINEERING_URL": "https://c.test/dex/api/v1",
               "AWC_RESOURCES_ORCHESTRATOR_URL": "https://a.test/api/v1"}
        with patch.dict(os.environ, env, clear=True), \
                patch.object(awc_resources, "_get_json", side_effect=lambda url, token: payloads[url]):
            rows = {row["id"]: row for row in awc_status.statuses("trino")["services"]}
        self.assertEqual({rows[key]["status"] for key in ("dataflow", "engineering", "orchestrator")}, {"Resources listed"})
        self.assertEqual(rows["dataflow"]["resources"][0]["name"], "core-banking-flows")
        self.assertIn("1 of 30", rows["engineering"]["detail"])
        self.assertEqual([item["name"] for item in rows["messaging"]["resources"]], ["call-center-logs"])
        self.assertEqual(rows["orchestrator"]["resources"][0]["detail"], "Paused")

        with patch.dict(os.environ, env, clear=True), self.assertLogs("axon-workbench"), \
                patch.object(awc_resources, "_get_json", return_value={"login": "page"}):
            status, detail, items = awc_resources.api_listing("engineering")
        self.assertEqual((status, items), ("Blocked", []))
        self.assertNotIn("c.test", detail)
        with self.assertRaises(ValueError):
            awc_resources._get_json("http://c.test/jobs", "token")

        with patch.object(awc_resources, "_rows", return_value=[("core_banking_db", "customer"), ("core_banking_db", "account")]):
            self.assertEqual(awc_resources.catalog_listing()[2][0]["detail"], "customer, account")
        with patch.object(awc_resources, "_rows", return_value=[("s3://private-bucket/file",)]):
            self.assertNotIn("private-bucket", str(awc_resources.storage_evidence()))
        with patch.object(awc_resources, "_rows", return_value=[]):
            self.assertIsNone(awc_resources.storage_evidence())

    def test_registry_inference_ranger_and_native_kafka_listings_follow_their_contracts(self):
        calls = []

        def fake_get(url, token, body=None, basic=None):
            calls.append((url, body, basic))
            return {
                "https://m.test/api/v2/models": {"models": [{"name": "qwen"}], "next_page_token": "more"},
                "https://i.test/api/v1alpha1/listEndpoints": {"endpoints": [{"name": "qwen-7b", "state": "Loaded",
                                                                            "url": "https://private.test"}]},
                "https://r.test/ranger/service/public/v2/api/policy": [
                    {"name": "bank-read", "service": "trino", "isEnabled": True,
                     "policyItems": [{"users": ["private-user"]}]}],
            }[url]

        env = {"AWC_RESOURCES_REGISTRY_URL": "https://m.test", "AWC_RESOURCES_INFERENCE_URL": "https://i.test",
               "AWC_RESOURCES_RANGER_URL": "https://r.test/ranger", "AWC_RESOURCES_RANGER_USER": "reader",
               "AWC_RESOURCES_RANGER_PASSWORD": "pw"}
        with patch.dict(os.environ, env, clear=True), patch.object(awc_resources, "_get_json", side_effect=fake_get):
            registry, inference, ranger = (awc_resources.api_listing(name) for name in ("registry", "inference", "ranger"))
        self.assertIn("more are available", registry[1])
        self.assertEqual(inference[2][0]["name"], "qwen-7b")
        self.assertNotIn("private.test", str(inference))
        self.assertIn(("https://i.test/api/v1alpha1/listEndpoints", {"namespace": "serving-default"}, None), calls)
        self.assertEqual(ranger[2][0]["detail"], "trino · enabled")
        self.assertNotIn("private-user", str(ranger))
        self.assertEqual(calls[-1][2], ("reader", "pw"))

        engines = {"data": [{"engine_deployment_id": "csa-1", "engine_type": "cloudera-streaming-analytics",
                             "status": "FAILED", "endpoints": [{"url": "https://ssb.test/private?key=1"}]}]}
        with patch.dict(os.environ, {"AWC_CONSOLE_URL": "https://console.test/"}, clear=True), \
                patch.object(auth, "access_token", return_value="awc-token"), \
                patch.object(awc_resources, "_get_json", return_value=engines) as get:
            console = awc_resources.api_listing("console")
        get.assert_called_once_with("https://console.test/api/v1/console/engine-deployments", "awc-token",
                                    query="limit=100")
        self.assertEqual(console[2][0]["detail"],
                         "cloudera-streaming-analytics · console status: FAILED · https://ssb.test")

        env = {"AWC_RESOURCES_ENGINEERING_URL": "https://c.test", "AWC_RESOURCES_ENGINEERING_TOKEN": "awc"}
        with patch.dict(os.environ, env, clear=True), patch.object(auth, "access_token", return_value="awc-token"), \
                patch.object(awc_resources, "_get_json", return_value={"jobs": []}) as get:
            awc_resources.api_listing("engineering")
        get.assert_called_once_with("https://c.test/jobs", "awc-token")

        admin, oauth = MagicMock(), types.SimpleNamespace(AbstractTokenProvider=object)
        admin.KafkaAdminClient.return_value.list_topics.return_value = ["payments", "__consumer_offsets"]
        modules = {"kafka": MagicMock(), "kafka.admin": admin, "kafka.net": MagicMock(),
                   "kafka.net.sasl": MagicMock(), "kafka.net.sasl.oauth": oauth}
        env = {"AWC_KAFKA_BOOTSTRAP": "broker.test:8443", "AWC_RESOURCES_MESSAGING_URL": "https://unused.test"}
        with patch.dict(os.environ, env, clear=True), patch.dict(sys.modules, modules), \
                patch.object(auth, "access_token", return_value="awc-token"):
            status, _, items = awc_resources.api_listing("messaging")
            options = admin.KafkaAdminClient.call_args.kwargs
            self.assertEqual(options["sasl_oauth_token_provider"].token(), "awc-token")
        self.assertEqual((status, [item["name"] for item in items]), ("Resources listed", ["payments"]))
        self.assertEqual(options["security_protocol"], "SASL_SSL")
        admin.KafkaAdminClient.return_value.close.assert_called_once()
        with patch.dict(os.environ, {"AWC_KAFKA_BOOTSTRAP": "https://broker.test"}, clear=True), \
                self.assertLogs("axon-workbench"):
            self.assertEqual(awc_resources.api_listing("messaging")[0], "Blocked")

    def test_repository_examples_are_parsed_and_kept_separate_from_live_resources(self):
        with patch.dict(os.environ, {}, clear=True):
            rows = {row["id"]: row for row in awc_status.statuses("sample")["services"]}
        self.assertTrue(all(row["resources"] == [] for row in rows.values()))
        self.assertIn("core-banking-flows", str(rows["dataflow"]["assets"]))
        self.assertEqual({item["name"] for item in rows["messaging"]["assets"]},
                         {"cbs-transactions-data", "call-center-logs"})
        for key in ("glue", "engineering", "orchestrator", "visualization", "inference"):
            self.assertTrue(rows[key]["assets"], key)

    def test_action_guidance_matches_check_scope_without_exposing_credentials(self):
        service = next(item for item in awc_status.SERVICES if item[0] == "dataflow")
        lakehouse = next(item for item in awc_status.SERVICES if item[0] == "lakehouse")
        env = {"AWC_STATUS_DATAFLOW_URL": "https://flow.example/health",
               "AWC_STATUS_DATAFLOW_TOKEN": "private-token"}
        with patch.dict(os.environ, env, clear=True):
            blocked = awc_status._result(service, "Blocked", "Failed")
            reachable = awc_status._result(service, "Reachable", "HTTP only")
            verified = awc_status._result(lakehouse, "Verified", "Read succeeded")
        self.assertIn("AWC_STATUS_DATAFLOW_URL", blocked["action"])
        self.assertIn("AWC_STATUS_DATAFLOW_TOKEN", blocked["action"])
        self.assertIn("restart", blocked["action"].lower())
        self.assertNotIn("private-token", json.dumps(blocked))
        self.assertIn("flow", reachable["action"])
        self.assertNotIn("AWC_STATUS_DATAFLOW_URL", reachable["action"])
        self.assertIn("one customer-table read", verified["action"])

    def test_links_expose_only_safe_configured_https_origins(self):
        env = {
            "AWC_CONSOLE_URL": "https://console.example/",
            "AWC_STATUS_DATAFLOW_URL": "https://flow.example/private-path",
            "AWC_STATUS_DATAFLOW_TOKEN": "private-token",
            "AWC_STATUS_GLUE_URL": "https://user:secret@glue.example/",
            "AWC_STATUS_STORAGE_URL": "https://storage.example/?token=secret",
            "TRINO_HOST": "trino.example",
            "TRINO_PORT": "8443",
        }
        with patch.dict(os.environ, env, clear=True), patch.object(awc_status, "_check_url") as check:
            data = awc_status.statuses("sample")
        check.assert_not_called()
        services = {item["id"]: item for item in data["services"]}
        self.assertEqual(data["console_url"], "https://console.example")
        self.assertEqual(services["dataflow"]["endpoint_url"], "https://flow.example")
        self.assertEqual(services["lakehouse"]["endpoint_url"], "https://trino.example:8443")
        self.assertIsNone(services["glue"]["endpoint_url"])
        self.assertIsNone(services["storage"]["endpoint_url"])
        self.assertNotIn("secret", json.dumps(data))
        self.assertNotIn("private-path", json.dumps(data))
        self.assertNotIn("private-token", json.dumps(data))
        for invalid in ("http://example.test", "https://[bad", "https://bad.example\\@other.test", "https://<placeholder>", "https://test:bad"):
            self.assertIsNone(awc_status._origin(invalid))

    def test_awc_document_links_point_to_existing_branch_files(self):
        class Links(HTMLParser):
            def __init__(self):
                super().__init__()
                self.links = []

            def handle_starttag(self, tag, attrs):
                if tag == "a":
                    self.links.append(dict(attrs).get("href", ""))

        parser = Links()
        parser.feed((app.ROOT / "index.html").read_text())
        prefix = "https://github.com/kuldeepsahu1105/cloudera-awc-usecase-artifacts/blob/axon-banking-workbench/"
        docs = [link for link in parser.links if link.startswith(prefix)]
        self.assertEqual(len(docs), 3)
        for link in docs:
            self.assertTrue((app.ROOT.parent / link.removeprefix(prefix)).is_file(), link)

    def test_trino_status_requires_configuration_and_a_real_table_query(self):
        service = next(item for item in awc_status.SERVICES if item[0] == "lakehouse")
        with patch.dict(os.environ, {}, clear=True), patch.object(workflows, "connection") as connect:
            self.assertEqual(awc_status._check_lakehouse(service)["status"], "Not configured")
            connect.assert_not_called()
        env = {"TRINO_HOST": "trino.example", "TRINO_USER": "analyst", "AXON_AUTH_MODE": "jwt", "TRINO_TOKEN": "private"}
        connection = MagicMock()
        with patch.dict(os.environ, env, clear=True), patch.object(workflows, "connection", return_value=connection):
            result = awc_status._check_lakehouse(service)
        self.assertEqual(result["status"], "Verified")
        self.assertTrue(result["checked_at"])
        connection.cursor.return_value.execute.assert_called_once_with("SELECT customer_id FROM glue.core_banking_db.customer LIMIT 1")
        connection.cursor.return_value.close.assert_called_once()
        connection.close.assert_called_once()
        connection = MagicMock()
        connection.cursor.return_value.execute.side_effect = RuntimeError("private token")
        with patch.dict(os.environ, env, clear=True), patch.object(workflows, "connection", return_value=connection), self.assertLogs("axon-workbench"):
            result = awc_status._check_lakehouse(service)
        self.assertEqual(result["status"], "Blocked")
        self.assertNotIn("private", result["detail"])
        connection.close.assert_called_once()

    def test_endpoint_checks_are_explicit_uncredentialed_and_do_not_follow_redirects(self):
        service = awc_status.SERVICES[0]
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(awc_status._check_url(service)["status"], "Not configured")
        for invalid in ("http://example.test/health", "https://user:secret@example.test/", "https://example.test/?key=secret", "https://[bad"):
            with self.subTest(url=invalid), patch.dict(os.environ, {service[4]: invalid}, clear=True):
                result = awc_status._check_url(service)
                self.assertEqual(result["status"], "Blocked")
                self.assertNotIn("secret", result["detail"])
        response = MagicMock()
        response.status = 200
        opener = MagicMock()
        opener.open.return_value.__enter__.return_value = response
        with patch.dict(os.environ, {service[4]: "https://example.test/health"}, clear=True), patch.object(awc_status, "build_opener", return_value=opener) as builder:
            result = awc_status._check_url(service)
        self.assertEqual(result["status"], "Reachable")
        self.assertTrue(result["checked_at"])
        self.assertTrue(any(isinstance(handler, auth.NoRedirect) for handler in builder.call_args.args))
        request = opener.open.call_args.args[0]
        self.assertIsNone(request.get_header("Authorization"))
        self.assertIsNone(request.get_header("Cookie"))
        self.assertIn("workload", result["detail"])
        with patch.dict(os.environ, {service[4]: "https://example.test/health", "AWC_STATUS_DATAFLOW_TOKEN": "private-token"}, clear=True), patch.object(awc_status, "build_opener", return_value=opener):
            result = awc_status._check_url(service)
        self.assertIn("with bearer token", result["detail"])
        self.assertEqual(opener.open.call_args_list[-2].args[0].get_header("Authorization"), "Bearer private-token")
        self.assertNotIn("private-token", str(result))
        with patch.dict(os.environ, {service[4]: "https://example.test/health", "AWC_STATUS_DATAFLOW_TOKEN": "awc"}, clear=True), \
                patch.object(auth, "access_token", return_value="app-token"), patch.object(awc_status, "build_opener", return_value=opener):
            awc_status._check_url(service)
        self.assertEqual(opener.open.call_args_list[-2].args[0].get_header("Authorization"), "Bearer app-token")

        page = MagicMock(status=200)
        page.headers.get_content_type.return_value = "text/html"
        page.read.return_value = b"<html>private-page</html>"
        opener.open.return_value.__enter__.return_value = page
        with patch.object(awc_resources, "build_opener", return_value=opener), \
                self.assertRaisesRegex(ValueError, "HTTP 200 text/html, 25 bytes, not JSON") as caught:
            awc_resources._get_json("https://example.test/jobs", "token")
        self.assertIsNone(caught.exception.__cause__)
        self.assertTrue(caught.exception.__suppress_context__)
        opener.open.side_effect = HTTPError("https://example.test/health", 403, "Forbidden", {}, None)
        with patch.dict(os.environ, {service[4]: "https://example.test/health"}, clear=True), patch.object(awc_status, "build_opener", return_value=opener):
            result = awc_status._check_url(service)
        self.assertEqual(result["status"], "Blocked")
        self.assertIn("HTTP 403", result["detail"])
        for location, expected in (("https://knox.test/gateway/knox-cdpsso/api/v1/websso?originalUrl=x", "Sign-in required"),
                                   ("https://example.test/moved;jsessionid=secret?originalUrl=x", "Blocked")):
            opener.open.side_effect = HTTPError("https://example.test/health", 302, "Found", {"Location": location}, None)
            with patch.dict(os.environ, {service[4]: "https://example.test/health"}, clear=True), patch.object(awc_status, "build_opener", return_value=opener):
                result = awc_status._check_url(service)
            self.assertEqual(result["status"], expected)
            self.assertNotIn("originalUrl", str(result))
            self.assertNotIn("secret", str(result))
        self.assertIn("to path /moved;", result["detail"])
        opener.open.reset_mock()
        home = MagicMock()
        home.__enter__.return_value.status = 200
        opener.open.side_effect = [HTTPError("https://example.test/", 302, "Found", {"Location": "/hue"}, None), home, home]
        with patch.dict(os.environ, {service[4]: "https://example.test/", "AWC_STATUS_DATAFLOW_TOKEN": "private-token"}, clear=True), \
                patch.object(awc_status, "build_opener", return_value=opener):
            result = awc_status._check_url(service)
        self.assertEqual(result["status"], "Reachable")
        followed = opener.open.call_args_list[-2].args[0]
        self.assertEqual((followed.full_url, followed.get_header("Authorization")), ("https://example.test/hue", "Bearer private-token"))
        opener.open.side_effect = [home, HTTPError("https://example.test/", 401, "Unauthorized", {}, None)]
        with patch.dict(os.environ, {service[4]: "https://example.test/", "AWC_STATUS_DATAFLOW_TOKEN": "private-token"}, clear=True), \
                patch.object(awc_status, "build_opener", return_value=opener):
            result = awc_status._check_url(service)
        self.assertEqual(result["status"], "Token accepted")
        self.assertNotIn("private-token", opener.open.call_args.args[0].get_header("Authorization"))


class ConfigurationTests(unittest.TestCase):
    def test_initial_html_marks_the_configured_source(self):
        for env, expected in [({}, "trino"), ({"AXON_DATA_SOURCE": "sample"}, "sample")]:
            with self.subTest(source=expected), patch.dict(os.environ, env, clear=True):
                html = app.index_html().decode()
                self.assertIn(f'data-default-source="{expected}"', html)
                self.assertIn(f'id="source-{expected}" type="button" aria-pressed="true"', html)
                other = "sample" if expected == "trino" else "trino"
                self.assertIn(f'id="source-{other}" type="button" aria-pressed="false"', html)
                self.assertNotIn("__AXON_", html)
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "invalid"}, clear=True), self.assertRaises(ValueError):
            app.index_html()

    def test_dotenv_loads_config_without_overriding_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / ".env"
            config.write_text("AXON_DATA_SOURCE=sample\nPORT=8081\nAWC_CLIENT_SECRET=local\n")
            with patch.object(app, "ROOT", Path(directory)), patch.dict(os.environ, {"PORT": "9090"}, clear=True):
                app.load_config()
                self.assertEqual(os.environ["AXON_DATA_SOURCE"], "sample")
                self.assertEqual(os.environ["AWC_CLIENT_SECRET"], "local")
                self.assertEqual(os.environ["PORT"], "9090")


class WorkbenchDataTests(unittest.TestCase):
    def test_default_requires_trino_configuration_without_fallback(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "TRINO_HOST"):
                app.load_data()

    def test_sample_mode_requires_explicit_opt_in(self):
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            result = app.load_data()
        self.assertEqual(result["source"], "sample")
        self.assertTrue(result["feedback"])
        self.assertTrue(result["campaigns"])

    def test_trino_reads_all_queries_with_jwt_and_closes_connection(self):
        cursor = MagicMock()
        cursor.description = [("EXAMPLE",)]
        cursor.fetchall.return_value = [("value",)]
        connection = MagicMock()
        connection.cursor.return_value = cursor
        fake_trino = types.SimpleNamespace(
            auth=types.SimpleNamespace(JWTAuthentication=MagicMock(return_value="auth")),
            dbapi=types.SimpleNamespace(connect=MagicMock(return_value=connection)),
        )
        env = {"TRINO_HOST": "trino.example", "TRINO_USER": "analyst", "AXON_AUTH_MODE": "jwt", "TRINO_TOKEN": "token"}
        with patch.dict(os.environ, env, clear=True), patch.dict(sys.modules, {"trino": fake_trino}):
            result = app.load_data()
        self.assertEqual(result["source"], "trino")
        self.assertEqual(result["feedback"], [{"example": "value"}])
        self.assertEqual(cursor.execute.call_count, len(app.QUERIES))
        fake_trino.auth.JWTAuthentication.assert_called_once_with("token")
        self.assertEqual(fake_trino.dbapi.connect.call_args.kwargs["http_scheme"], "https")
        self.assertTrue(fake_trino.dbapi.connect.call_args.kwargs["verify"])
        cursor.close.assert_called_once()
        connection.close.assert_called_once()


class WorkflowTests(unittest.TestCase):
    def test_explicit_source_switch_is_per_request_and_never_falls_back(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(workflows.load_workflow("customers", {"source": "sample"})["source"], "sample")
            self.assertEqual(workflows.load_details("customers", {"source": "sample", "id": "1008"})["source"], "sample")
            with self.assertRaisesRegex(ValueError, "TRINO_HOST"):
                workflows.load_workflow("customers", {})
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            with self.assertRaisesRegex(ValueError, "TRINO_HOST"):
                workflows.load_workflow("customers", {"source": "trino"})
            self.assertEqual(workflows.load_workflow("customers", {})["source"], "sample")
        with self.assertRaisesRegex(ValueError, "Data source"):
            workflows.load_workflow("customers", {"source": "unknown"})

    def test_filters_are_parameterized_and_apply_before_pagination(self):
        filters = workflows.parse_filters("service", {"q": "x' OR 1=1 --", "branch": "12", "from": "2026-01-01", "status": "Open"})
        clause, values = workflows.where_clause(workflows.WORKFLOWS["service"], filters)
        self.assertNotIn(filters["q"], clause)
        self.assertIn(filters["q"], values)
        self.assertIn(12, values)
        self.assertIn("2026-01-01", values)

    def test_invalid_filters_are_rejected(self):
        for workflow, values in [
            ("service", {"branch": "1 OR 1=1"}),
            ("service", {"from": "not-a-date"}),
            ("service", {"from": "2026-12-01", "to": "2026-01-01"}),
            ("operations", {"status": "Open"}),
            ("campaigns", {"branch": "1"}),
            ("service", {"sort": "date; DROP TABLE feedback"}),
            ("service", {"direction": "desc; DROP TABLE feedback"}),
        ]:
            with self.subTest(workflow=workflow, values=values), self.assertRaises(ValueError):
                workflows.parse_filters(workflow, values)

    def test_sample_filters_update_chart_and_pagination(self):
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            data = workflows.load_workflow("service", {"status": "Open"})
            later_page = workflows.load_workflow("service", {"status": "Open", "page": "1"})
        self.assertEqual(data["total"], 1)
        self.assertEqual(data["chart"], [{"label": "Open", "value": 1}])
        self.assertEqual(data["secondary_chart"], [{"label": "Service", "value": 1}])
        self.assertEqual(data["analytics"]["trend"], [{"day": "2026-11-18", "value": 1}])
        self.assertEqual(data["analytics"]["heatmap"], [{"category": "Open", "series": "Service", "value": 1}])
        self.assertEqual(data["rows"][0]["feedback_id"], 1041)
        self.assertEqual(later_page["rows"], [])
        self.assertEqual(later_page["total"], 1)

    def test_sample_service_requests_are_filterable_feedback_with_customer_context(self):
        data = workflows.load_workflow("service", {"source": "sample", "status": "Resolved"})
        self.assertEqual(data["source"], "sample")
        self.assertEqual({row["feedback_id"] for row in data["rows"]}, {1037, 1038})
        self.assertTrue(all("Sample service request:" in row["feedback_comment"] for row in data["rows"]))
        self.assertTrue(all(row["customer_id"] == 1008 for row in data["rows"]))
        detail = workflows.load_details("customers", {"source": "sample", "id": "1008"})
        self.assertTrue({1037, 1038}.issubset({row["feedback_id"] for row in detail["sections"]["feedback"]}))

    def test_activity_trend_limits_dates_and_omits_invalid_values(self):
        rows = [{"feedback_date": f"2026-11-{day:02}", "feedback_status": "Open", "feedback_type": "Service"} for day in range(1, 17)]
        rows.extend([{"feedback_date": "invalid", "feedback_status": "Open", "feedback_type": "Service"}, {"feedback_date": "2026-11-16", "feedback_status": "Open", "feedback_type": "Service"}])
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True), patch.dict(app.SAMPLE, {"feedback": rows}):
            data = workflows.load_workflow("service", {})
        trend = data["analytics"]["trend"]
        self.assertEqual(len(trend), 14)
        self.assertEqual(trend[0], {"day": "2026-11-03", "value": 1})
        self.assertEqual(trend[-1], {"day": "2026-11-16", "value": 2})
        self.assertEqual(data["analytics"]["heatmap"], [{"category": "Open", "series": "Service", "value": 18}])

    def test_sample_related_records_use_selected_customer(self):
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            data = workflows.load_details("customers", {"id": "1008"})
        self.assertEqual(data["sections"]["calls"][0]["customerid"], 1008)
        self.assertEqual(data["sections"]["accounts"][0]["branch_id"], 12)
        self.assertEqual(data["sections"]["transactions"][0]["account_number"], data["sections"]["accounts"][0]["account_number"])
        self.assertTrue(all(row["customer_id"] == 1008 for row in data["sections"]["feedback"]))

    def test_transaction_explorer_filters_sorts_and_finds_account(self):
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            filtered = workflows.load_workflow("transactions", {"status": "Completed", "branch": "12", "from": "2026-11-18"})
            sorted_rows = workflows.load_workflow("transactions", {"sort": "amount", "direction": "asc"})["rows"]
            account = workflows.load_details("transactions", {"id": str(filtered["rows"][0]["account_number"])})
        self.assertEqual(filtered["total"], 1)
        self.assertEqual(filtered["rows"][0]["transaction_id"], 2001)
        self.assertEqual(filtered["chart"], [{"label": "Deposit", "value": 1}])
        self.assertEqual(filtered["secondary_chart"], [{"label": "Completed", "value": 1}])
        self.assertEqual([row["transaction_id"] for row in sorted_rows], [2002, 2001])
        self.assertEqual(account["sections"]["accounts"][0]["customer_id"], 1008)
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            self.assertEqual(workflows.load_details("transactions", {"id": "999"})["sections"]["accounts"], [])

    def test_transaction_filters_are_parameterized(self):
        filters = workflows.parse_filters("transactions", {"q": "x' OR 1=1 --", "status": "Completed", "branch": "12"})
        clause, values = workflows.where_clause(workflows.WORKFLOWS["transactions"], filters)
        self.assertNotIn(filters["q"], clause)
        self.assertIn(filters["q"], values)
        self.assertIn(12, values)
        self.assertEqual(workflows.DETAILS["transactions"]["accounts"][0].count("?"), 1)

    def test_customer_link_filter_is_exact(self):
        filters = workflows.parse_filters("customers", {"customer_id": "1008"})
        clause, values = workflows.where_clause(workflows.WORKFLOWS["customers"], filters)
        self.assertIn("c.customer_id = ?", clause)
        self.assertEqual(values, [1008])
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            self.assertEqual(workflows.load_workflow("customers", {"customer_id": "100"})["total"], 0)
        with self.assertRaises(ValueError):
            workflows.parse_filters("service", {"customer_id": "1008"})

    def test_customer_transactions_match_account_number_without_duplicate_rows(self):
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        conn.execute("ATTACH DATABASE ':memory:' AS core_banking_db")
        conn.execute("CREATE TABLE core_banking_db.account (customer_id INTEGER, account_number INTEGER)")
        conn.execute('CREATE TABLE core_banking_db."transaction" (transaction_id INTEGER, account_number INTEGER, transaction_date TEXT, transaction_type TEXT, transaction_status TEXT, amount REAL, currency_type TEXT, branch_id INTEGER)')
        conn.executemany("INSERT INTO core_banking_db.account VALUES (?, ?)", [(1, 101), (1, 101), (2, 102)])
        conn.executemany('INSERT INTO core_banking_db."transaction" VALUES (?, ?, ?, ?, ?, ?, ?, ?)', [
            (11, 101, "2026-01-01", "Deposit", "Completed", 4, "USD", 1),
            (12, 102, "2026-01-02", "Withdrawal", "Completed", 5, "USD", 1),
        ])
        sql = workflows.DETAILS["customers"]["transactions"][0].replace("glue.core_banking_db.", "core_banking_db.")
        rows = conn.execute(sql, [1]).fetchall()
        self.assertEqual([row[0] for row in rows], [11])

    def test_branch_lookup_does_not_multiply_or_remove_fact_rows(self):
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        conn.execute("ATTACH DATABASE ':memory:' AS branch_management_db")
        conn.execute("CREATE TABLE branch_management_db.branches (branch_id INTEGER, branch_name TEXT)")
        conn.execute("CREATE TABLE branch_management_db.daily_operations (operation_id TEXT, branch_id INTEGER)")
        conn.executemany("INSERT INTO branch_management_db.branches VALUES (?, ?)", [(1, "North"), (1, "South"), (2, "West"), (2, "West")])
        conn.executemany("INSERT INTO branch_management_db.daily_operations VALUES (?, ?)", [("same", 1), ("same", 1), ("other", 2), ("missing", 3)])
        source = workflows.WORKFLOWS["operations"]["from"].replace("glue.branch_management_db.", "branch_management_db.")
        rows = conn.execute(f"SELECT o.operation_id, b.branch_name FROM {source} ORDER BY o.operation_id, b.branch_name").fetchall()
        self.assertEqual(rows, [("missing", None), ("other", "West"), ("same", "Multiple branch names"), ("same", "Multiple branch names")])

    def test_related_section_failure_does_not_hide_other_details(self):
        conn = MagicMock()
        def result(cursor, sql, values):
            if 'FROM glue.core_banking_db."transaction"' in sql:
                raise RuntimeError("unavailable")
            return [{"record": 1}]
        with patch.dict(os.environ, {}, clear=True), patch.object(workflows, "connection", return_value=conn), patch.object(workflows, "query", side_effect=result), patch.object(workflows.LOG, "exception"):
            data = workflows.load_details("customers", {"id": "1"})
        self.assertIn("transactions", data["section_errors"])
        self.assertIn("accounts", data["sections"])
        self.assertNotIn("transactions", data["sections"])

    def test_live_query_uses_parameters_and_closes_connection(self):
        cursor = MagicMock()
        cursor.description = [("total",)]
        cursor.fetchall.side_effect = [[(1,)], [("Open",)], [("Service",)], [(42,)]]
        conn = MagicMock()
        conn.cursor.return_value = cursor
        with patch.dict(os.environ, {}, clear=True), patch.object(workflows, "connection", return_value=conn), patch.object(workflows, "trend_query", return_value=[]), patch.object(workflows, "heatmap_query", return_value=[]):
            result = workflows.load_workflow("service", {"q": "Ada", "sort": "status", "direction": "asc", "page": "1"})
        self.assertEqual(result["total"], 1)
        self.assertEqual(cursor.execute.call_count, 4)
        for call in cursor.execute.call_args_list:
            self.assertNotIn("Ada", call.args[0])
            self.assertIn("Ada", call.args[1])
        self.assertIn("ORDER BY f.feedback_status ASC NULLS LAST, f.feedback_id OFFSET 25 LIMIT 25", cursor.execute.call_args_list[-1].args[0])
        cursor.close.assert_called_once()
        conn.close.assert_called_once()

    def test_analytics_queries_parameterize_filters_and_categories(self):
        filters = workflows.parse_filters("service", {"q": "Ada"})
        spec = workflows.WORKFLOWS["service"]
        where, values = workflows.where_clause(spec, filters)
        with patch.object(workflows, "query", return_value=[]) as query:
            workflows.trend_query(None, spec, where, values)
            workflows.heatmap_query(None, spec, where, values, [{"label": "O'Reilly", "value": 1}], [{"label": "Service", "value": 1}])
        trend_call, heatmap_call = query.call_args_list
        self.assertIn("LIMIT 14", trend_call.args[1])
        self.assertNotIn("Ada", trend_call.args[1])
        self.assertNotIn("O'Reilly", heatmap_call.args[1])
        self.assertEqual(heatmap_call.args[2], values + ["O'Reilly", "Service"])

    def test_analytics_failures_are_reported_without_hiding_records(self):
        conn = MagicMock()
        def result(cursor, sql, values):
            return [{"total": 1}] if "count(*) AS total" in sql else [{"feedback_id": 1}]
        with patch.dict(os.environ, {}, clear=True), patch.object(workflows, "connection", return_value=conn), patch.object(workflows, "query", side_effect=result), patch.object(workflows, "chart_query", return_value=[]), patch.object(workflows, "trend_query", side_effect=RuntimeError("unavailable")), patch.object(workflows.LOG, "exception"):
            data = workflows.load_workflow("service", {})
        self.assertIn("trend", data["analytics_errors"])
        self.assertEqual(data["rows"], [{"feedback_id": 1}])

    def test_query_failure_is_not_replaced_with_sample(self):
        cursor = MagicMock()
        cursor.execute.side_effect = RuntimeError("query failed")
        connection = MagicMock()
        connection.cursor.return_value = cursor
        fake_trino = types.SimpleNamespace(
            auth=types.SimpleNamespace(JWTAuthentication=MagicMock()),
            dbapi=types.SimpleNamespace(connect=MagicMock(return_value=connection)),
        )
        env = {"TRINO_HOST": "trino.example", "TRINO_USER": "analyst", "AXON_AUTH_MODE": "jwt", "TRINO_TOKEN": "token"}
        with patch.dict(os.environ, env, clear=True), patch.dict(sys.modules, {"trino": fake_trino}):
            with self.assertRaisesRegex(RuntimeError, "query failed"):
                app.load_data()
        cursor.close.assert_called_once()
        connection.close.assert_called_once()


class AuthenticationTests(unittest.TestCase):
    def setUp(self):
        auth._cached_token = None
        auth._cache_key = None
        auth._expires_at = 0

    def test_access_key_exchange_is_default_and_refreshes(self):
        env = {"AWC_CONSOLE_URL": "https://awc.example", "AWC_CLIENT_ID": "id", "AWC_CLIENT_SECRET": "secret"}
        response = MagicMock()
        response.read.side_effect = [json.dumps({"access_token": "first", "expires_in": 120}).encode(),
                                     json.dumps({"access_token": "second", "expires_in": 120}).encode()]
        opener = MagicMock()
        opener.open.return_value.__enter__.return_value = response
        with patch.dict(os.environ, env, clear=True), patch.object(auth, "build_opener", return_value=opener), patch.object(auth.time, "monotonic", side_effect=[0, 59, 61, 61]):
            self.assertEqual(auth.access_token(), "first")
            self.assertEqual(auth.access_token(), "first")
            self.assertEqual(auth.access_token(), "second")
        self.assertEqual(opener.open.call_count, 2)
        request = opener.open.call_args_list[0].args[0]
        self.assertEqual(request.full_url, "https://awc.example/api/v1/auth/access-keys/token")
        self.assertEqual(request.data, b"grant_type=client_credentials")
        self.assertEqual(request.get_header("Authorization"), "Basic aWQ6c2VjcmV0")

    def test_jwt_is_explicit_and_never_uses_exchange(self):
        with patch.dict(os.environ, {"AXON_AUTH_MODE": "jwt", "TRINO_TOKEN": "jwt"}, clear=True), patch.object(auth, "build_opener") as opener:
            self.assertEqual(auth.access_token(), "jwt")
            opener.assert_not_called()
        with patch.dict(os.environ, {"TRINO_TOKEN": "jwt"}, clear=True):
            with self.assertRaisesRegex(ValueError, "AWC_CONSOLE_URL"):
                auth.access_token()

    def test_exchange_rejects_untrusted_url_and_invalid_response(self):
        env = {"AWC_CONSOLE_URL": "http://awc.example", "AWC_CLIENT_ID": "id", "AWC_CLIENT_SECRET": "secret"}
        with patch.dict(os.environ, env, clear=True), self.assertRaisesRegex(ValueError, "HTTPS"):
            auth.access_token()
        env["AWC_CONSOLE_URL"] = "https://awc.example"
        opener = MagicMock()
        opener.open.return_value.__enter__.return_value.read.return_value = b'{"access_token":"x"}'
        with patch.dict(os.environ, env, clear=True), patch.object(auth, "build_opener", return_value=opener), self.assertRaisesRegex(RuntimeError, "invalid response"):
            auth.access_token()


if __name__ == "__main__":
    unittest.main()
