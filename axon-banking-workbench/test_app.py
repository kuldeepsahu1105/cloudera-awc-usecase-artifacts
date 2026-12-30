import os
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import app
import auth
import workflows


class ConfigurationTests(unittest.TestCase):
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
        self.assertEqual(data["rows"][0]["feedback_id"], 1041)
        self.assertEqual(later_page["rows"], [])
        self.assertEqual(later_page["total"], 1)

    def test_sample_related_records_use_selected_customer(self):
        with patch.dict(os.environ, {"AXON_DATA_SOURCE": "sample"}, clear=True):
            data = workflows.load_details("customers", {"id": "1008"})
        self.assertEqual(data["sections"]["calls"][0]["customerid"], 1008)
        self.assertEqual(data["sections"]["accounts"][0]["branch_id"], 12)
        self.assertTrue(all(row["customer_id"] == 1008 for row in data["sections"]["feedback"]))

    def test_live_query_uses_parameters_and_closes_connection(self):
        cursor = MagicMock()
        cursor.description = [("total",)]
        cursor.fetchall.side_effect = [[(1,)], [("Open",)], [(42,)]]
        conn = MagicMock()
        conn.cursor.return_value = cursor
        with patch.dict(os.environ, {}, clear=True), patch.object(workflows, "connection", return_value=conn):
            result = workflows.load_workflow("service", {"q": "Ada", "sort": "status", "direction": "asc", "page": "1"})
        self.assertEqual(result["total"], 1)
        self.assertEqual(cursor.execute.call_count, 3)
        for call in cursor.execute.call_args_list:
            self.assertNotIn("Ada", call.args[0])
            self.assertIn("Ada", call.args[1])
        self.assertIn("ORDER BY f.feedback_status ASC NULLS LAST, f.feedback_id OFFSET 25 LIMIT 25", cursor.execute.call_args_list[-1].args[0])
        cursor.close.assert_called_once()
        conn.close.assert_called_once()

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
        self.assertIn(b"grant_type=client_credentials", request.data)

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
