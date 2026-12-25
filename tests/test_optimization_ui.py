import hashlib
import tempfile
import unittest
from pathlib import Path

from bs4 import BeautifulSoup
from fastapi.testclient import TestClient

from neurodaily.webapp import create_app


class OptimizationWorkbenchTests(unittest.TestCase):
    def test_campus_workbench_only_links_to_available_configuration_tools(self):
        from neurodaily.optimization_ui import render_agent
        local = BeautifulSoup(render_agent(), "html.parser")
        self.assertIsNotNone(local.select_one('a[href="/agent/builder"]'))
        campus = BeautifulSoup(render_agent(campus=True), "html.parser")
        self.assertIsNone(campus.select_one('a[href="/agent/builder"], a[href="/assistant"]'))
        campus = BeautifulSoup(render_agent(campus=True, assistant=True), "html.parser")
        self.assertIsNotNone(campus.select_one('a[href="/assistant"]'))

    def test_local_workbench_preserves_manual_preview_and_serves_pinned_deep_chat(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = TestClient(create_app(str(Path(tmp) / "config.json")))
            page = BeautifulSoup(client.get("/settings").text, "html.parser")
            advanced = page.select_one('section[aria-labelledby="advanced_search_title"]')
            self.assertIsNotNone(advanced.select_one("#search_preview_button"))
            self.assertIsNotNone(advanced.select_one('a[href="/agent"]'))
            self.assertIn("检索配置优化工作台", advanced.select_one('a[href="/agent"]').text)
            self.assertIsNone(advanced.select_one("#optimization-workbench"))
            page = BeautifulSoup(client.get("/agent").text, "html.parser")
            self.assertIn("检索配置优化工作台", client.get("/desktop").text)
            workbench = page.select_one("#optimization-workbench")
            self.assertEqual(workbench.select_one("#optimization-title").text, "检索配置优化工作台")
            self.assertEqual(workbench["data-workbench-version"], "5")
            self.assertIsNone(workbench.select_one('#optimization-enabled'))
            feedback = workbench.select_one('#optimization-use-report-feedback[type="checkbox"]')
            self.assertTrue(feedback.has_attr('checked'))
            self.assertIsNotNone(workbench.select_one('label[for="optimization-text"]'))
            self.assertIsNotNone(workbench.select_one("#optimization-status[role='status']"))
            limits = workbench.select_one("#optimization-max-sources")
            self.assertEqual((limits["min"], limits["max"], limits["value"]), ("1", "14", "10"))
            for field_id, maximum in (("online-requests", "600"), ("online-seconds", "900")):
                online = workbench.select_one(f"#optimization-{field_id}")
                self.assertEqual((online["min"], online["max"], online["value"]), ("1", maximum, "120"))
            model_limit = workbench.select_one("#optimization-model-max-tokens")
            self.assertEqual((model_limit["type"], model_limit["min"], model_limit["step"]), ("number", "1", "1"))
            self.assertFalse(model_limit.has_attr("required"))
            self.assertFalse(model_limit.has_attr("value"))
            self.assertIsNotNone(workbench.select_one("#optimization-budget-usage"))
            plan = workbench.select_one("section#optimization-plan[hidden]")
            self.assertIsNotNone(plan.select_one("#optimization-plan-details"))
            self.assertIsNotNone(plan.select_one("#optimization-confirm-plan[disabled]"))
            gate = workbench.select_one("#optimization-label-gate[hidden]")
            self.assertIsNotNone(gate.select_one("#optimization-view-needed"))
            self.assertIsNotNone(gate.select_one("#optimization-reassess[disabled]"))
            self.assertIsNotNone(workbench.select_one("#optimization-handoff[hidden] #optimization-clear-handoff"))
            self.assertIsNotNone(workbench.select_one('#optimization-version-restore[disabled]'))
            self.assertIsNotNone(workbench.select_one('#optimization-version-retry[hidden]'))
            script = page.select_one('script[src^="/static/optimization/workbench.js?"]')
            self.assertEqual(script["type"], "module")
            self.assertEqual(client.get(script["src"]).status_code, 200)
            bundle = client.get("/static/optimization/deep-chat.js")
            self.assertEqual(bundle.status_code, 200)
            self.assertEqual(
                hashlib.sha256(bundle.content).hexdigest(),
                "6844eaf354e19d50dcdd8ee78968d6ae32ccd4b9f15a883902d60e93d69caf84",
            )
            license_text = client.get("/static/optimization/DEEP-CHAT-LICENSE.txt").text
            self.assertIn("Copyright (c) 2024 Ovidijus Parsiunas", license_text)
