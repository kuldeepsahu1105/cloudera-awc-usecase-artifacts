import io
import json
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import app
import awc_actions

KEY = "test-operator-key-123456"
LIVE = {
    "AXON_DATA_SOURCE": "trino", "AXON_ACTIONS_OPERATOR_KEY": KEY,
    "AXON_ACTION_CDE_ENABLED": "true", "AXON_ACTION_CDE_JOBS": "summary",
    "AWC_RESOURCES_ENGINEERING_URL": "https://cde.example/dex/api/v1", "AWC_ACTIONS_ENGINEERING_TOKEN": "write-token",
    "AXON_ACTION_DATAFLOW_ENABLED": "true", "AXON_ACTION_DATAFLOW_GROUPS": "group-1",
    "AWC_RESOURCES_DATAFLOW_URL": "https://nifi.example/nifi-api", "AWC_ACTIONS_DATAFLOW_TOKEN": "write-token",
    "AXON_ACTION_NOTES_ENABLED": "true", "AXON_NOTES_TABLE": "axon.banking_app.service_notes",
    "TRINO_HOST": "trino.example", "TRINO_USER": "analyst",
}


class ActionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.audit = Path(directory.name) / "audit.jsonl"
        environment = patch.dict("os.environ", {**LIVE, "AXON_AUDIT_LOG": str(self.audit)}, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        awc_actions._pending.clear()
        awc_actions._failures.clear()

    def review(self, **params):
        with patch("awc_actions._call", return_value={"name": "summary", "type": "spark"}):
            return awc_actions.preview({"action": "cde", "target": "summary", **params})

    def test_everything_is_off_by_default_and_in_sample_mode(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertFalse(any(action["enabled"] for action in awc_actions.describe()["actions"]))
        with patch.dict("os.environ", {"AXON_DATA_SOURCE": "sample"}):
            self.assertFalse(any(action["enabled"] for action in awc_actions.describe()["actions"]))
            with self.assertRaisesRegex(awc_actions.ActionError, "not enabled"):
                self.review()

    def test_confirmed_run_happens_once_and_is_audited_without_secrets(self):
        code = self.review()["confirmation"]
        with patch("awc_actions._call", return_value={"id": 7}) as call:
            result = awc_actions.execute({"confirmation": code, "operator": "Asha"})
            with self.assertRaisesRegex(awc_actions.ActionError, "already used"):
                awc_actions.execute({"confirmation": code, "operator": "Asha"})
        call.assert_called_once_with("cde", "POST", "/jobs/summary/run", {})
        self.assertEqual(result["outcome"], "accepted")
        log = self.audit.read_text()
        self.assertEqual([json.loads(line)["event"] for line in log.splitlines()], ["attempt", "accepted"])
        self.assertNotIn("write-token", log)
        self.assertNotIn(KEY, log)

    def test_targets_outside_the_allowlist_are_refused_before_any_call(self):
        with patch("awc_actions._call") as call:
            with self.assertRaisesRegex(awc_actions.ActionError, "allowlist"):
                awc_actions.preview({"action": "cde", "target": "other"})
        call.assert_not_called()

    def test_failures_never_read_as_success(self):
        for error, outcome in ((HTTPError("u", 403, "no", {}, None), "rejected"),
                               (HTTPError("u", 500, "no", {}, None), "unknown"), (TimeoutError(), "unknown")):
            code = self.review()["confirmation"]
            with patch("awc_actions._call", side_effect=error):
                self.assertEqual(awc_actions.execute({"confirmation": code, "operator": "Asha"})["outcome"], outcome)

    def test_unwritable_audit_log_blocks_the_call(self):
        code = self.review()["confirmation"]
        with patch.dict("os.environ", {"AXON_AUDIT_LOG": str(self.audit / "missing" / "log")}), \
                patch("awc_actions._call") as call:
            with self.assertRaisesRegex(awc_actions.ActionError, "nothing was sent"):
                awc_actions.execute({"confirmation": code, "operator": "Asha"})
        call.assert_not_called()

    def test_dataflow_uses_the_reviewed_group_and_state(self):
        group = {"component": {"name": "Ingest"}, "runningCount": 2}
        with patch("awc_actions._call", return_value=group):
            plan = awc_actions.preview({"action": "dataflow", "target": "group-1", "state": "STOPPED"})
        with patch("awc_actions._call", return_value={"id": "group-1", "state": "STOPPED"}) as call:
            awc_actions.execute({"confirmation": plan["confirmation"], "operator": "Asha"})
        call.assert_called_once_with("dataflow", "PUT", "/flow/process-groups/group-1",
                                     {"id": "group-1", "state": "STOPPED"})

    def test_notes_insert_only_into_the_app_table(self):
        with patch("awc_actions._query", side_effect=[[("Complaint", "Open")], []]):
            plan = awc_actions.preview({"action": "note", "target": "1041", "note": "Called back'; --"})
        with patch("awc_actions._query") as query:
            awc_actions.execute({"confirmation": plan["confirmation"], "operator": "Asha"})
        sql, values = query.call_args.args
        self.assertTrue(sql.startswith("INSERT INTO axon.banking_app.service_notes "))
        self.assertNotIn("Called back", sql)
        self.assertIn("Called back'; --", values)
        for table in ("glue.core_banking_db.feedback", "axon.app.t; DROP TABLE x"):
            with patch.dict("os.environ", {"AXON_NOTES_TABLE": table}):
                self.assertIsNone(awc_actions._notes_table())

    def test_post_requires_same_origin_custom_header_and_operator_key(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base = f"http://127.0.0.1:{server.server_address[1]}"
        good = {"Origin": base, "X-Axon-Action": "1", "Content-Type": "application/json",
                "X-Axon-Operator-Key": KEY}

        def status(**changes):
            headers = {name: value for name, value in {**good, **changes}.items() if value is not None}
            request = Request(f"{base}/api/actions/execute", data=b'{"confirmation":"x","operator":"Asha"}', headers=headers)
            try:
                with urlopen(request) as response:
                    return response.status
            except HTTPError as error:
                with error:
                    return error.code

        self.assertEqual(status(), 409)
        for changes in ({"Origin": "https://evil.example"}, {"Origin": None}, {"X-Axon-Action": None},
                        {"Content-Type": "text/plain"}, {"Host": "evil.example"}):
            self.assertEqual(status(**changes), 403, changes)
        for _ in range(5):
            self.assertEqual(status(**{"X-Axon-Operator-Key": "wrong"}), 401)
        self.assertEqual(status(), 429)


if __name__ == "__main__":
    unittest.main()
