from contextlib import closing, contextmanager
from datetime import date, timedelta
import importlib.util
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from neurodaily.config import DEFAULT_CONFIG, OPTIONAL_SOURCES
from neurodaily.optimization import Optimizer, _drafts_from_message, _propose, pareto
from neurodaily.optimization_api import router
from neurodaily.optimization_evidence import CAPTURE_VERSION
from neurodaily.optimization_store import Conflict, LabelsChanged, Store
from neurodaily.sources import BUILTIN, http as source_http


def result(recall, information, errors=1, cost=1):
    return {
        "eligible": True,
        "metrics": {"recall": recall, "information_gain": information, "false_positives": errors, "cost": cost},
        "baseline_metrics": {"recall": 0.5, "information_gain": 1, "false_positives": 1, "cost": 1},
    }


class SearchOptimizationTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.path = self.directory / "config.json"
        self.base = DEFAULT_CONFIG()
        self.base.save(str(self.path))
        self.store = Store(self.directory / "optimizer.db")
        self.optimizer = Optimizer(str(self.path), self.store)
        self.scope, _ = self.optimizer.current()

    def test_draft_parser_accepts_complete_json_with_common_gateway_wrappers(self):
        payload = '{"candidates":[{"title":"Trial","patch":{"search":{"query":"memory"}}}]}'
        wrapped = "Draft follows.\n```json\n" + payload + "\n```\nEnd of draft."
        for content in (payload, wrapped, [{"type": "text", "text": payload}]):
            with self.subTest(content=content):
                draft, = _drafts_from_message({"content": content})
                self.assertEqual(draft["patch"]["search"]["query"], "memory")
        self.assertEqual(_drafts_from_message({"content": '{"candidates": []}'}), [])

    def test_draft_parser_exposes_safe_failures_for_truncation_blank_and_invalid_json(self):
        cases = [
            ({"finish_reason": "length", "content": '{"candidates": ['}, "长度上限"),
            ({"finish_reason": "content_filter", "content": ""}, "拦截"),
            ({"finish_reason": "stop", "content": "   "}, "空草案"),
            ({"content": '{"candidates": draft-secret'}, "无法解析为 JSON"),
            ({"content": '{"candidates": ["unknown"]}'}, "缺少配置补丁"),
        ]
        for message, expected in cases:
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, expected) as error:
                _drafts_from_message(message)
            self.assertNotIn("draft-secret", str(error.exception))

    def test_propose_requests_json_and_falls_back_only_for_an_unsupported_json_option(self):
        fixture = {"base_url": "https://model.example.test/v1", "model": "fixture", "max_tokens": 6000}
        request = httpx.Request("POST", fixture["base_url"] + "/chat/completions")
        response = httpx.Response(400, text="Unsupported parameter: response_format", request=request)
        unsupported = httpx.HTTPStatusError("unsupported", request=request, response=response)
        run = {"id": "a" * 32, "round": 1, "allow_tradeoffs": False, "model_max_tokens": 12000}
        with patch("neurodaily.optimization.ai_summary.load_cfg", return_value=fixture), \
             patch("neurodaily.optimization.ai_summary.api_key", return_value="sample"), \
             patch("neurodaily.optimization.ai_summary._chat_request",
                   side_effect=[unsupported, {"content": '{"candidates":[]}'}]) as model:
            self.assertEqual(_propose(run, {}, [], self.base), [])
        first, second = model.call_args_list
        self.assertEqual(first.kwargs["response_format"], {"type": "json_object"})
        self.assertEqual(first.args[4], 12000)
        self.assertEqual(second.args[4], 12000)
        self.assertIsNone(second.kwargs["response_format"])

    def test_incomplete_response_interrupts_drafting_without_discarding_finished_trials(self):
        run = self.optimizer.launch("Improve recall")
        trial = {"id": "fixture", "version": "baseline-fixture", "title": "Earlier trial"}
        evidence = {"version": CAPTURE_VERSION, "sources": [], "window": {}, "captures": {}}
        self.store.update(self.scope, run["id"], {"stage": "propose", "round": 1,
                                                 "snapshot": evidence, "trials": [trial]})
        provider = {"base_url": "https://model.example.test/v1", "model": "fixture", "max_tokens": 8000}
        with patch("neurodaily.optimization.public_evidence", return_value=evidence), \
             patch("neurodaily.optimization.ai_summary.load_cfg", return_value=provider), \
             patch("neurodaily.optimization.ai_summary.api_key", return_value="sample"), \
             patch("neurodaily.optimization.ai_summary._chat_request",
                   return_value={"finish_reason": "length", "content": '{"candidates":['}) as model:
            self.optimizer.tick(Event())
        self.assertIsNone(model.call_args.args[4])
        saved = self.store.get(self.scope, run["id"])
        self.assertEqual((saved["status"], saved["stage"], saved["round"]), ("interrupted", "propose", 1))
        self.assertEqual(saved["trials"], [trial])
        self.assertIn("长度上限", saved["error"])
        model.assert_called_once()

    def test_model_quota_waits_until_retry_after_and_resumes_drafting(self):
        run = self.optimizer.launch("Improve recall", rounds=1)
        evidence = {"version": CAPTURE_VERSION, "sources": [], "window": {}, "captures": {}}
        self.store.update(self.scope, run["id"], {"stage": "propose", "snapshot": evidence})
        provider = {"base_url": "https://model.example.test/v1", "model": "fixture"}
        request = httpx.Request("POST", provider["base_url"] + "/chat/completions")
        response = httpx.Response(429, headers={"Retry-After": "14"}, request=request)
        limited = httpx.HTTPStatusError("Account quota", request=request, response=response)
        now = 100.0
        with (patch("neurodaily.optimization.time", side_effect=lambda: now),
              patch("neurodaily.optimization.public_evidence", return_value=evidence),
              patch("neurodaily.optimization.ai_summary.load_cfg", return_value=provider),
              patch("neurodaily.optimization.ai_summary.api_key", return_value="sample"),
              patch("neurodaily.optimization.ai_summary._chat_request",
                    side_effect=[limited, {"content": '{"candidates": []}'}]) as model):
            self.assertEqual(self.optimizer.tick(Event()), 14)
            paused = self.store.get(self.scope, run["id"])
            self.assertEqual((paused["status"], paused["stage"], paused["round"]), ("queued", "propose", 0))
            self.assertEqual(paused["model_retry_at"], 114)
            now = 113
            self.assertEqual(self.optimizer.tick(Event()), 1)
            self.assertEqual(model.call_count, 1)
            now = 114
            self.optimizer.tick(Event())
        finished = self.store.get(self.scope, run["id"])
        self.assertEqual((finished["status"], finished["round"]), ("completed", 1))
        self.assertEqual(finished["model_retry_attempts"], 0)
        self.assertEqual(model.call_count, 2)

    @contextmanager
    def fake_trials(self):
        first = {"title": "broaden", "patch": {"search": {"query": "neuroscience"}}}
        second = {"title": "qualify", "patch": {"search": {"query": "neuroscience AND cortex"}}}

        def score(_snapshot, _base, candidate, **_kw):
            return result(1, 2) if "AND" in candidate.search["query"] else result(0.6, 2, errors=30)

        with patch("neurodaily.optimization.capture_evidence",
                   return_value={"version": CAPTURE_VERSION, "sources": [{"source": "pubmed", "status": "healthy"}],
                                 "window": {}, "captures": {}}), \
                patch("neurodaily.optimization.public_evidence", side_effect=lambda evidence: evidence), \
                patch("neurodaily.optimization._propose", side_effect=[[first], [second]]) as model, \
                patch("neurodaily.optimization.evaluate_candidate", side_effect=score), \
                patch("neurodaily.optimization.verify_candidate", return_value=result(1, 2)) as holdout, \
                patch("neurodaily.optimization.recent_history", return_value=[]):
            yield model, holdout

    @staticmethod
    def drain(optimizer, run_id):
        stop = Event()
        for _ in range(30):
            row = optimizer.store.get(optimizer.scope_for(optimizer.current()[1].profile), run_id)
            if row["status"] != "running":
                return
            optimizer._step(optimizer.current()[0], run_id, stop)
        raise AssertionError("Expected the optimisation loop to finish")

    def test_update_after_trials_and_review_before_apply(self):
        queued = self.optimizer.launch("Find cortex articles", rounds=2)
        run_id = queued["id"]
        self.store.update(self.scope, run_id, {"status": "running"})
        with self.fake_trials() as (model, holdout):
            self.drain(self.optimizer, run_id)
        review = self.store.get(self.scope, run_id)
        self.assertEqual(review["status"], "review")
        self.assertEqual(model.call_count, 2)
        holdout.assert_called_once()
        self.assertEqual([row["title"] for row in review["candidates"]], ["qualify"])
        self.assertEqual(self.path.read_bytes().decode("utf-8").count("neuroscience AND cortex"), 0)
        with self.assertRaises(LookupError):
            self.optimizer.command(run_id, "accept", "unverified")
        candidate = review["candidates"][0]["id"]
        self.optimizer.command(run_id, "accept", candidate)
        with patch("neurodaily.optimization_graph.invoke"):
            self.optimizer.tick(Event())
        self.assertEqual(self.optimizer.current()[1].search["query"], "neuroscience AND cortex")
        self.optimizer.command(run_id, "rollback")
        self.optimizer.tick(Event())
        self.assertEqual(self.optimizer.current()[1].version(), self.base.version())
        self.assertEqual(self.store.get(self.scope, run_id)["status"], "rolled_back")

    def test_config_compare_and_swap(self):
        self.base.global_keywords = ["changed externally"]
        self.base.save(str(self.path))
        self.assertRaises(ValueError, DEFAULT_CONFIG().save, str(self.path), expected_version="old")
        self.assertEqual(self.optimizer.current()[1].global_keywords, ["changed externally"])

    def test_proposal_context_excludes_other_conversations(self):
        first = self.optimizer.launch("Only for the first conversation")
        self.store.update(self.scope, first["id"], {"status": "completed"})
        conversation = self.store.conversation(self.scope, self.base.profile, new=True)
        second = self.optimizer.launch("Only for the second conversation", conversation_id=conversation)
        self.store.update(self.scope, second["id"], {"status": "running", "stage": "propose",
                                                   "snapshot": {"version": CAPTURE_VERSION, "sources": []}})
        with patch("neurodaily.optimization._propose", return_value=[]) as propose:
            self.optimizer._step(self.scope, second["id"], Event())
        self.assertEqual([row["text"] for row in propose.call_args.args[2]], ["Only for the second conversation"])

    def test_application_conflicts_with_revised_labels_at_accept_and_commit(self):
        self.store.label(self.scope, ["pmid:17"], True)
        for during_review in (True, False):
            with self.subTest(during_review=during_review):
                run = self.optimizer.launch("Find cortex articles", rounds=2)["id"]
                self.store.update(self.scope, run, {"status": "running"})
                with self.fake_trials():
                    self.drain(self.optimizer, run)
                identifier = self.store.get(self.scope, run)["candidates"][0]["id"]
                if during_review:
                    self.store.label(self.scope, ["pmid:17"], False)
                    with self.assertRaises(LabelsChanged):
                        self.optimizer.command(run, "accept", identifier)
                else:
                    self.optimizer.command(run, "accept", identifier)
                    self.store.label(self.scope, ["pmid:17"], False)
                    self.optimizer.tick(Event())
                self.assertEqual(self.optimizer.current()[1].version(), self.base.version())
                self.assertTrue(self.optimizer.state()["run"]["labels_changed"])
                self.assertEqual(self.store.get(self.scope, run)["status"], "review")
                self.optimizer.command(run, "reject")
                self.store.label(self.scope, ["pmid:17"], True)

    def test_trial_records_are_paginated_and_distinct_by_phase_and_draft(self):
        from fastapi import FastAPI

        run = self.optimizer.launch("Try cortex separately")
        self.store.update(self.scope, run["id"], {"trials": [{"id": "candidate-a", "title": "A",
                         "added": [{"ids": [f"pmid:{n}"]} for n in range(51)]}],
                         "verified": [{"id": "candidate-a", "title": "A", "lost": [{"ids": ["pmid:2"]}]}]})
        app = FastAPI()
        app.include_router(router(self.optimizer))
        client = TestClient(app)
        diagnostics = client.get("/api/optimization").json()["trial_diagnostics"]
        self.assertEqual([(row["phase"], row["added_count"], row["lost_count"]) for row in diagnostics],
                         [("development", 51, 0), ("holdout", 0, 1)])
        path = f'/api/optimization/runs/{run["id"]}/trials/candidate-a/records'
        page = client.get(path, params={"phase": "development", "direction": "added", "offset": 50, "limit": 1})
        self.assertEqual(page.json(), {"total": 51, "records": [{"ids": ["pmid:50"]}]})
        holdout = client.get(path, params={"phase": "holdout", "direction": "lost"})
        self.assertEqual(holdout.json(), {"total": 1, "records": [{"ids": ["pmid:2"]}]})

    def test_plan_is_offline_and_confirmed_scope_cannot_change(self):
        from fastapi import FastAPI

        app = FastAPI()
        app.include_router(router(self.optimizer))
        client = TestClient(app)
        endpoint = "/api/optimization"
        payload = {"text": "Keep the articles from PubMed", "rounds": 2, "max_sources": 1}
        with patch("neurodaily.optimization.capture_evidence") as capture, \
                patch("neurodaily.optimization._propose") as model:
            first = client.post(f"{endpoint}/plan", json=payload)
            second = client.post(f"{endpoint}/plan", json=payload)
        self.assertEqual(first.status_code, 200)
        preview = first.json()
        self.assertEqual(preview, second.json())
        self.assertEqual(preview["sources"], [{"enabled": True, "name": "pubmed"}])
        self.assertEqual(preview["budget"]["rounds"], 2)
        self.assertIsNone(preview["budget"]["model_max_tokens"])
        self.assertEqual((date.fromisoformat(preview["evidence_window"]["end"])
                          - date.fromisoformat(preview["evidence_window"]["start"])).days, 29)
        self.assertFalse(self.store.path.exists())
        capture.assert_not_called()
        model.assert_not_called()
        guard = {"expected_base_version": preview["base_version"],
                 "expected_plan_fingerprint": preview["plan_fingerprint"]}
        changed_scope = client.post(f"{endpoint}/messages", json={**payload, **guard, "max_sources": 2})
        self.assertEqual(changed_scope.status_code, 409)
        custom = {**payload, "model_max_tokens": 12000}
        self.assertEqual(client.post(f"{endpoint}/messages", json={**custom, **guard}).status_code, 409)
        custom_plan = client.post(f"{endpoint}/plan", json=custom).json()
        self.assertEqual(custom_plan["budget"]["model_max_tokens"], 12000)
        custom_guard = {**guard, "expected_plan_fingerprint": custom_plan["plan_fingerprint"]}
        accepted = client.post(f"{endpoint}/messages", json={**custom, **custom_guard})
        self.assertEqual(accepted.status_code, 200)
        self.assertEqual(accepted.json()["run"]["model_max_tokens"], 12000)
        run = self.store.get(self.scope, accepted.json()["run"]["id"])
        self.assertEqual(run["model_max_tokens"], 12000)
        self.assertEqual(run["evidence_plan"], custom_plan)
        for invalid in (0, -1, True, 1.5):
            with self.subTest(model_max_tokens=invalid):
                self.assertEqual(client.post(f"{endpoint}/plan", json={**payload, "model_max_tokens": invalid}).status_code,
                                 422)
        self.optimizer.command(run["id"], "cancel")
        self.base.global_keywords = ["Revised offline"]
        self.base.save(str(self.path))
        self.assertEqual(client.post(f"{endpoint}/messages", json={**payload, **guard}).status_code, 409)
        self.assertEqual(client.post(f"{endpoint}/messages", json=payload).status_code, 200)

    @unittest.skipUnless(importlib.util.find_spec("langgraph"), "LangGraph dependencies unavailable")
    def test_same_run_reassesses_each_frozen_window_after_restart(self):
        from fastapi import FastAPI

        self.base.sources = {name: {"enabled": name == "pubmed"} for name in set(BUILTIN) | set(OPTIONAL_SOURCES)}
        self.base.journals = []
        self.base.search = {"query": "TI=attention"}
        self.base.save(str(self.path))
        proposal = {"title": "Include memory", "patch": {"search": {"query": "TI=attention OR TI=memory"}}}
        today = date.today()

        def fetch(config, name, start, end, *, broad=False):
            rows = [{"title": title, "source": name, "kind": "paper", "date": (today - timedelta(days=age)).isoformat(),
                     "url": "", "extra": {"pmid": identifier}}
                    for title, identifier, age in [("Attention", "1", 17), ("Memory", "2", 16),
                                                   ("Attention", "3", 5), ("Memory", "4", 4)]]
            rows = [row for row in rows if start <= row["date"] <= end and (
                broad or config.search["query"] != "TI=attention" or row["title"] == "Attention")]
            return rows, {"status": "ok", "coverage": "full", "captured": len(rows), "request_count": 1}

        run = self.optimizer.launch("Review memory research", max_sources=1, rounds=1)
        run_id = run["id"]
        endpoint = f"/api/optimization/runs/{run_id}"

        def restart():
            optimizer = Optimizer(str(self.path), Store(self.store.path))
            app = FastAPI()
            app.include_router(router(optimizer))
            return optimizer, TestClient(app)

        with patch("neurodaily.optimization_evidence._fetch", side_effect=fetch) as source, \
                patch("neurodaily.optimization.recent_history", return_value=[]), \
                patch("neurodaily.optimization._propose", return_value=[proposal]) as model:
            self.optimizer.tick(Event())
            optimizer, client = restart()
            state = optimizer.state()["run"]
            self.assertEqual(state["status"], "awaiting_labels")
            self.assertEqual(state["label_gate"], {"phase": "development", "candidate_count": 1,
                                                   "needed_count": 2, "labels_changed": False})
            self.assertEqual(client.post("/api/optimization/messages", json={"text": "Replace this trial"}).status_code,
                             409)
            self.assertEqual(client.post(f"{endpoint}/reassess", json={}).status_code, 409)
            self.assertEqual(client.post(f"{endpoint}/cancel").json()["run"]["status"], "cancelled")
            self.assertEqual(client.post(f"{endpoint}/resume").json()["run"]["status"], "awaiting_labels")
            optimizer.tick(Event())
            self.assertEqual(source.call_count, 5)
            draft_id = optimizer.state()["trial_diagnostics"][0]["id"]

            def needed(phase):
                return client.get(f"{endpoint}/trials/{draft_id}/records",
                                  params={"phase": phase, "direction": "needed"}).json()["records"]

            self.assertEqual({tuple(row["ids"]) for row in needed("development")}, {("pmid:1",), ("pmid:2",)})
            client.post("/api/optimization/labels", json={"ids": ["pmid:1"], "relevant": False})
            result = client.post(f"{endpoint}/reassess", json={})
            self.assertEqual(result.json()["run"]["status"], "queued")
            optimizer.tick(Event())
            self.assertEqual(source.call_count, 5)
            self.assertEqual(optimizer.state()["run"]["label_gate"]["needed_count"], 1)
            client.post("/api/optimization/labels", json={"ids": ["pmid:2"], "relevant": True})
            self.assertEqual(client.post(f"{endpoint}/reassess").status_code, 200)
            optimizer.tick(Event())
            self.assertEqual(source.call_count, 6)
            self.assertEqual(optimizer.state()["run"]["label_gate"]["phase"], "holdout")
            self.assertEqual(needed("holdout")[0]["ids"], ["pmid:4"])

            optimizer, client = restart()
            client.post("/api/optimization/labels", json={"ids": ["pmid:4"], "relevant": True})
            self.assertEqual(client.post(f"{endpoint}/reassess").status_code, 200)
            optimizer.tick(Event())
            reviewed = optimizer.state()["run"]
            self.assertEqual(reviewed["id"], run_id)
            self.assertEqual(reviewed["status"], "review")
            self.assertEqual(reviewed["candidates"][0]["details"]["relevant_added_count"], 1)
            self.assertEqual(reviewed["candidates"][0]["metrics"]["relevant_records"], 1)
            self.assertNotIn("_observation", reviewed["candidates"][0])
            self.assertEqual(source.call_count, 6)
            model.assert_called_once()

    def test_status_uses_projection_and_revision_tracks_visible_changes(self):
        from fastapi import FastAPI

        app = FastAPI()
        app.include_router(router(self.optimizer))
        client = TestClient(app)
        run = self.optimizer.launch("A large evidence request")
        path = f'/api/optimization/status?conversation_id={run["conversation_id"]}'
        self.store.update(self.scope, run["id"], {"evidence": "x" * 100_000})
        with patch.object(self.store, "get", side_effect=AssertionError("Do not load evidence during polling")):
            first = client.get(path).json()
            self.assertEqual(first["run"]["stage"], "capture")
            self.assertNotIn("evidence", first["run"])
            self.assertEqual(client.get(path).json()["revision"], first["revision"])
        self.store.update(self.scope, run["id"], {"status": "running", "stage": "evaluate", "round": 2})
        second = client.get(path).json()
        self.assertNotEqual(first["revision"], second["revision"])
        self.assertEqual(second["run"]["round"], 2)
        self.store.begin_budget(run["id"], "round:2", 3, 20)
        self.store.reserve_request(self.scope, run["id"], "round:2")
        third = client.get(path).json()
        self.assertEqual(third["revision"], second["revision"])
        self.assertEqual(third["budget_usage"][0]["requests"], 1)
        restored = self.optimizer.state(run["conversation_id"])
        self.assertEqual(restored["revision"], second["revision"])
        self.assertIn("evidence", restored)

    def test_request_limit_covers_redirects_retries_and_resumed_phase(self):
        run = self.optimizer.launch("Probe one source", online_requests=2)
        self.store.update(self.scope, run["id"], {"status": "running"})
        dispatched = []

        def response(request):
            dispatched.append(request.url.path)
            if request.url.path == "/start":
                return httpx.Response(302, headers={"location": "/article"})
            return httpx.Response(500)

        with httpx.Client(transport=httpx.MockTransport(response), follow_redirects=True,
                          event_hooks=source_http._source_get_events) as client:
            with patch.object(source_http, "_client", client), source_http.capture_requests() as diagnostics:
                _, use = self.optimizer._online(self.scope, run, "round:1", Event(), lambda: source_http.get(
                    "https://example.test/start", retries=2, backoff=0))
            restored = Optimizer(str(self.path), Store(self.store.path))
            with patch.object(source_http, "_client", client):
                restored._online(self.scope, run, "round:1", Event(), lambda: source_http.get(
                    "https://example.test/start", retries=0))
        self.assertEqual(dispatched, ["/start", "/article"])
        self.assertEqual(diagnostics.request_count, 2)
        self.assertEqual((use["requests"], use["reason"]), (2, "online_request_budget_exhausted"))

    def test_capture_keeps_finished_requests_and_automatically_uses_another_batch(self):
        run = self.optimizer.launch("PubMed", rounds=1, max_sources=2, online_requests=3)
        self.store.update(self.scope, run["id"], {"status": "running"})
        sent = []

        def response(request):
            sent.append(str(request.url))
            return httpx.Response(200)

        def fetch(_config, name, start, end, *, broad=False):
            with source_http.capture_requests() as diagnostic:
                source_http.get(f"https://example.test/{name}/{start}/{broad}", retries=0)
                return [], {**diagnostic.as_dict(0), "captured": 0}

        with httpx.Client(transport=httpx.MockTransport(response), event_hooks=source_http._source_get_events) as client:
            with patch.object(source_http, "_client", client), patch("neurodaily.optimization.recent_history", return_value=[]), \
                 patch("neurodaily.optimization_evidence._fetch", side_effect=fetch), \
                 patch("neurodaily.optimization._propose", return_value=[]) as model:
                delay = self.optimizer.tick(Event())
                queued = self.store.get(self.scope, run["id"])
                self.assertEqual((queued["status"], queued["stage"]), ("queued", "capture"))
                self.assertGreater(delay, 0)
                self.assertEqual(len(sent), 3)
                model.assert_not_called()
                restored = Optimizer(str(self.path), Store(self.store.path))
                with patch("neurodaily.optimization.time", return_value=queued["evidence_retry_at"]):
                    restored.tick(Event())
                model.assert_called_once()
        completed = self.optimizer.state(run["conversation_id"])
        self.assertGreater(len(sent), 3)
        self.assertEqual(len(set(sent)), len(sent))
        self.assertEqual(completed["run"]["status"], "completed")
        self.assertEqual(completed["run"]["blockers"], [])
        self.assertTrue(completed["evidence"])

    def test_incomplete_holdout_resumes_before_promoting_candidate_to_review(self):
        run = self.optimizer.launch("Probe two holdout records", rounds=2, online_requests=1)
        self.store.update(self.scope, run["id"], {"status": "running"})

        def verify(*args, **kwargs):
            for path in ("/one", "/two"):
                def probe():
                    return source_http.get("https://example.test" + path, retries=0) is not None
                kwargs.get("checkpoint", lambda _key, call: call())(path, probe)
            return result(1, 2)

        with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200)),
                          event_hooks=source_http._source_get_events) as client:
            with self.fake_trials(), patch.object(source_http, "_client", client), \
                 patch("neurodaily.optimization.verify_candidate", side_effect=verify):
                self.optimizer.tick(Event())
                queued = self.store.get(self.scope, run["id"])
                self.assertEqual((queued["status"], queued["stage"]), ("queued", "verify"))
                self.assertFalse(queued["verified"])
                with patch("neurodaily.optimization.time", return_value=queued["evidence_retry_at"]):
                    self.optimizer.tick(Event())
        completed = self.optimizer.state(run["conversation_id"])
        self.assertEqual(completed["run"]["status"], "review")
        self.assertEqual(completed["run"]["candidates"][0]["title"], "qualify")
        batches = [use for use in completed["budget_usage"] if use["phase"].startswith("holdout")]
        self.assertEqual([use["requests"] for use in batches], [1, 1])

    def test_failed_holdout_uses_remaining_rounds_for_a_new_draft(self):
        run = self.optimizer.launch("Find a verified improvement", rounds=2)
        first = {"title": "First draft", "patch": {"search": {"query": "TI=attention"}}}
        second = {"title": "Revised draft", "patch": {"search": {"query": "TI=memory"}}}
        with self.fake_trials(), patch("neurodaily.optimization._propose", side_effect=[[first], [second]]) as model, \
             patch("neurodaily.optimization.evaluate_candidate", return_value=result(1, 2)), \
             patch("neurodaily.optimization.verify_candidate", side_effect=[
                 {**result(1, 2), "eligible": False, "reasons": ["native_trial_incomplete"]}, result(1, 2)
             ]) as verify:
            self.optimizer.tick(Event())
        state = self.optimizer.state()["run"]
        self.assertEqual(state["id"], run["id"])
        self.assertEqual(state["status"], "review")
        self.assertEqual([row["title"] for row in state["candidates"]], ["Revised draft"])
        self.assertEqual(model.call_args_list[1].args[0]["holdout_cycle"], 2)
        self.assertEqual(verify.call_count, 2)

    def test_refining_unapplied_draft_preserves_prior_search_edits(self):
        self.base.search = {"query": "TI=attention", "rules": {"trial": "TS=memory"}}
        self.base.save(str(self.path))
        first = self.optimizer.launch("Broaden the paper search")
        previous = {"id": "first-draft", "title": "Include cortical research",
                    "patch": {"search": {"query": "TI=cortex", "rules": {"trial": None}}}}
        self.store.update(self.scope, first["id"], {"status": "review", "stage": "review", "choices": [previous]})
        conversation = first["conversation_id"]
        text = "以上一份草案为基础，只把论文排序改为最新发布。"
        plan = self.optimizer.plan(text, conversation_id=conversation, rounds=1)
        self.assertEqual(plan["refinement"], {"run_id": first["id"], "candidate_id": "first-draft",
                                             "title": previous["title"]})
        fresh = self.optimizer.plan("从当前配置重新开始，不用上一份草案。", conversation_id=conversation)
        self.assertNotIn("refinement", fresh)
        run = self.optimizer.launch(text, conversation_id=conversation, rounds=1,
                                    expected_plan_fingerprint=plan["plan_fingerprint"])
        with self.fake_trials(), patch("neurodaily.optimization._propose", return_value=[
                {"title": "Latest first", "patch": {"search": {"sort": "latest"}}}
        ]) as propose:
            self.optimizer.tick(Event())
        self.assertEqual(propose.call_args.args[3].search, {"query": "TI=cortex", "rules": {}})
        finished = self.optimizer.state()["run"]
        draft = finished.get("draft_candidate") or finished["candidates"][0]
        exported = self.optimizer.export_candidate(run["id"], draft["id"])["config"]
        self.assertEqual(exported["search"], {"query": "TI=cortex", "sort": "latest", "rules": {}})
        self.assertEqual(self.optimizer.current()[1].search, self.base.search)

    def test_equal_development_finalists_can_get_independent_results(self):
        self.optimizer.launch("Check both retrieval alternatives", rounds=1)
        first = {"title": "Missing holdout labels", "patch": {"search": {"query": "TI=attention"}}}
        other = {"title": "Verified without further labels", "patch": {"search": {"query": "TI=memory"}}}
        unjudged = {**result(1, 2), "eligible": False, "needed": [{"ids": ["pmid:15"]}],
                    "_observation": {"baseline": {}}, "reasons": ["native_trial_changes_need_relevance_judgments"]}
        with self.fake_trials(), patch("neurodaily.optimization._propose", return_value=[first, other]), \
             patch("neurodaily.optimization.evaluate_candidate", return_value=result(1, 2)), \
             patch("neurodaily.optimization.verify_candidate", side_effect=[unjudged, result(1, 2)]) as verify:
            self.optimizer.tick(Event())
        state = self.optimizer.state()["run"]
        self.assertEqual(state["status"], "review")
        self.assertEqual([row["title"] for row in state["candidates"]], [other["title"]])
        self.assertEqual(verify.call_count, 2)

    def test_blocked_trial_still_offers_a_new_downloadable_configuration(self):
        from fastapi import FastAPI
        from neurodaily.profile_exchange import import_profile

        run = self.optimizer.launch("Improve recall", rounds=1)
        idea = {"title": "Follow cortical circuits", "patch": {"search": {"query": "TI=cortex"}}}
        blocked = {**result(1, 2), "eligible": False, "reasons": ["changed_source_unavailable"],
                   "details": {"unavailable_changed_sources": ["openalex"]}}
        with self.fake_trials(), patch("neurodaily.optimization._propose", return_value=[idea]), \
             patch("neurodaily.optimization.evaluate_candidate", return_value=blocked):
            self.optimizer.tick(Event())
        app = FastAPI()
        app.include_router(router(self.optimizer))
        client = TestClient(app)
        review = client.get("/api/optimization").json()["run"]
        self.assertEqual(review["status"], "completed")
        draft = review["draft_candidate"]
        self.assertEqual(draft["title"], idea["title"])
        self.assertEqual(draft["details"]["unavailable_changed_sources"], ["openalex"])
        self.assertNotIn("no_positive_relevance_judgment_in_window", draft["reasons"])
        self.assertNotIn("patch", draft)
        root = f'/api/optimization/runs/{run["id"]}'
        downloaded = client.get(f'{root}/candidates/{draft["id"]}/export')
        self.assertEqual(downloaded.status_code, 200)
        self.assertIn("attachment", downloaded.headers["Content-Disposition"])
        config, _ = import_profile(downloaded.json(), self.base)
        self.assertEqual(config.search["query"], "TI=cortex")
        self.assertEqual(client.post(root + "/accept", json={"candidate_id": draft["id"]}).status_code, 409)
        self.assertEqual(self.optimizer.current()[1].version(), self.base.version())
        self.base.profile = "another-workspace"
        self.base.save(str(self.path))
        self.assertEqual(client.get(f'{root}/candidates/{draft["id"]}/export').status_code, 404)

    def test_no_valid_model_change_still_offers_a_safe_alternative(self):
        from neurodaily.profile_exchange import export_profile

        run = self.optimizer.launch("Prioritize relevant papers when reviewing reports", rounds=1)
        with self.fake_trials(), patch("neurodaily.optimization._propose", return_value=[]):
            self.optimizer.tick(Event())
        review = self.optimizer.state()["run"]
        draft = review["draft_candidate"]
        downloaded = self.optimizer.export_candidate(run["id"], draft["id"])["config"]
        self.assertEqual(downloaded["search"]["sort"], "relevance")
        self.assertEqual(downloaded["search"].get("query", ""), self.base.search.get("query", ""))
        self.assertEqual(downloaded["sources"], export_profile(self.base)["config"]["sources"])
        self.assertEqual(draft["review_state"], "draft_pending")

    def test_unsupported_arxiv_query_never_runs_or_applies(self):
        proposal = {"id": "ignored", "title": "Change arXiv query",
                    "patch": {"sources": {"arxiv": {"query": 'ti:"cortex"'}}}}
        run = self.optimizer.launch("Include cortex", rounds=1)
        with (self.fake_trials(), patch("neurodaily.optimization._propose", return_value=[proposal]),
              patch("neurodaily.optimization.evaluate_candidate") as evaluate):
            self.optimizer.tick(Event())
        evaluate.assert_not_called()
        self.assertEqual(self.optimizer.state()["run"]["trial_count"], 0)

        self.store.update(self.scope, run["id"], {"drafts": [proposal]})
        archived = self.optimizer.state()["run"]["draft_candidate"]
        self.assertEqual(archived["unsupported_query_sources"], ["arxiv"])
        self.assertEqual(self.optimizer.export_candidate(run["id"], proposal["id"])["config"]["sources"]["arxiv"]["query"],
                         'ti:"cortex"')
        with self.assertRaisesRegex(Conflict, "适配器不执行"):
            self.optimizer.command(run["id"], "apply-draft", proposal["id"])
        self.assertEqual(self.optimizer.current()[1].version(), self.base.version())

    def test_three_draft_rounds_only_trial_and_export_an_importable_candidate(self):
        from fastapi import FastAPI
        from neurodaily.profile_exchange import MAX_BYTES, import_profile

        def proposal(title, patch):
            return {"title": title, "patch": patch}

        rounds = [
            [proposal("Oversize", {"global_keywords": ["词" * 90000]}),
             proposal("String switch", {"sources": {"pubmed": {"enabled": "false"}}})],
            [proposal("Unknown discipline field", {"disciplines": [
                {"name": "Memory", "keywords": ["memory"], "required_topic": "cortex"}]}),
             proposal("Invalid query", {"search": {"query": "TI=("}})],
            [proposal("Invalid Unicode", {"global_keywords": ["\ud800"]}),
             proposal("Include memory", {"search": {"query": "TI=attention OR TI=memory"}})],
        ]
        run = self.optimizer.launch("Include memory", rounds=3)
        with (self.fake_trials(), patch("neurodaily.optimization._propose", side_effect=rounds) as model,
              patch("neurodaily.optimization.evaluate_candidate", return_value=result(1, 2)) as evaluate):
            self.optimizer.tick(Event())
        self.assertEqual(model.call_count, 3)
        evaluate.assert_called_once()
        state = self.optimizer.state()["run"]
        self.assertEqual((state["round"], state["trial_count"], state["status"]), (3, 1, "review"))
        candidate, = state["candidates"]
        self.assertEqual(candidate["title"], "Include memory")
        app = FastAPI()
        app.include_router(router(self.optimizer))
        download = TestClient(app).get(f'/api/optimization/runs/{run["id"]}/candidates/{candidate["id"]}/export')
        self.assertEqual(download.status_code, 200)
        self.assertLessEqual(len(download.content), MAX_BYTES)
        imported, _ = import_profile(download.json(), self.base)
        self.assertEqual(imported.search["query"], "TI=attention OR TI=memory")

    def test_previously_stored_oversize_proposal_is_replaced_by_an_importable_fallback(self):
        from neurodaily.profile_exchange import import_profile

        run = self.optimizer.launch("Start with the existing profile", rounds=1)
        self.store.update(self.scope, run["id"], {"status": "completed", "drafts": [{
            "id": "oversize", "patch": {"global_keywords": ["词" * 90000]}, "title": "Oversize",
        }]})
        fallback = self.optimizer.state()["run"]["draft_candidate"]
        self.assertNotEqual(fallback["id"], "oversize")
        with self.assertRaises(LookupError):
            self.optimizer.export_candidate(run["id"], "oversize")
        imported, _ = import_profile(self.optimizer.export_candidate(run["id"], fallback["id"]), self.base)
        self.assertEqual(imported.search["sort"], "relevance")

    def test_legacy_budget_termination_can_restart_under_the_same_run_id(self):
        run = self.optimizer.launch("Resume interrupted evidence", rounds=1)
        self.store.update(self.scope, run["id"], {"status": "completed", "stage": "done",
                                                 "blockers": ["online_request_budget_exhausted"]})
        retry = self.optimizer.command(run["id"], "resume")
        self.assertEqual((retry["id"], retry["status"], retry["stage"]), (run["id"], "queued", "capture"))
        self.assertEqual(retry["blockers"], [])

    def test_budget_without_progress_pauses_instead_of_certifying_a_partial_trial(self):
        run = self.optimizer.launch("Probe two inseparable requests", rounds=2, online_requests=1)

        def capture(*args, checkpoint, **kwargs):
            def one_observation():
                for path in ("/first", "/second"):
                    source_http.get("https://example.test" + path, retries=0)
                return []
            checkpoint("single", one_observation)
            return {"version": CAPTURE_VERSION, "sources": [], "window": {}}

        with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200)),
                          event_hooks=source_http._source_get_events) as client:
            with patch.object(source_http, "_client", client), \
                 patch("neurodaily.optimization.capture_evidence", side_effect=capture), \
                 patch("neurodaily.optimization._propose") as model:
                self.optimizer.tick(Event())
                queued = self.store.get(self.scope, run["id"])
                with patch("neurodaily.optimization.time", return_value=queued["evidence_retry_at"]):
                    self.optimizer.tick(Event())
                model.assert_not_called()
        paused = self.store.get(self.scope, run["id"])
        self.assertEqual((paused["status"], paused["stage"]), ("interrupted", "capture"))
        self.assertEqual(self.optimizer.command(run["id"], "resume")["status"], "queued")

    def test_time_limit_and_cancellation_stop_further_http(self):
        run = self.optimizer.launch("Probe time and then stop", online_seconds=1)
        self.store.update(self.scope, run["id"], {"status": "running"})
        for stop_early in (False, True):
            with self.subTest(stop_early=stop_early):
                sent, clock, stop = [], [100.0], Event()

                def response(request):
                    sent.append(request.extensions["timeout"])
                    if stop_early:
                        stop.set()
                    else:
                        clock[0] += 2
                    return httpx.Response(200)

                def fetch_pair():
                    for path in ("/first", "/second"):
                        source_http.get("https://example.test" + path, timeout=20, retries=0)

                with httpx.Client(transport=httpx.MockTransport(response), event_hooks=source_http._source_get_events) as client:
                    with patch.object(source_http, "_client", client), \
                         patch("neurodaily.optimization_store.time", side_effect=lambda: clock[0]):
                        _, use = self.optimizer._online(self.scope, run, f"phase-{stop_early}", stop, fetch_pair)
                self.assertEqual(len(sent), 1)
                self.assertLessEqual(sent[0]["read"], 1)
                self.assertEqual(use["reason"], None if stop_early else "online_time_budget_exhausted")

    def test_report_feedback_defaults_on_and_is_frozen_in_the_plan(self):
        self.store.record_feedback(self.scope, ["pmid:15"], False, "2026-11-11",
                                   report_id=20, record_key="article-token", title="Result", source="biorxiv",
                                   journal="", rules=["tag:test"])
        default = self.optimizer.plan("Check the topic")
        self.assertEqual(default["report_feedback"], {"enabled": True, "count": 1})
        opted_out = self.optimizer.plan("Check the topic", use_report_feedback=False)
        self.assertEqual(opted_out["report_feedback"], {"enabled": False, "count": 0})
        self.assertNotEqual(default["plan_fingerprint"], opted_out["plan_fingerprint"])
        requested = self.optimizer.launch("Check the topic", expected_plan_fingerprint=default["plan_fingerprint"])
        self.assertIn("biorxiv", requested["focus_sources"])
        self.assertEqual(requested["report_feedback"][0]["rules"], ["tag:test"])
        self.assertEqual(requested["report_feedback"][0]["report_id"], 20)
        self.assertEqual(requested["labels"], [])
        self.assertEqual(self.store.report_feedback(self.scope, 20), {"article-token": False})
        self.assertEqual(self.store.report_feedback("other", 20), {})
        self.store.record_feedback(self.scope, ["pmid:15"], True, "2026-11-12",
                                   report_id=21, record_key="article-token", title="Result", source="biorxiv",
                                   journal="", rules=[])
        self.assertTrue(self.store.report_feedback(self.scope, 21)["article-token"])
        self.assertFalse(self.store.report_feedback(self.scope, 20)["article-token"])
        self.assertEqual(self.optimizer.state()["report_feedback"], requested["report_feedback"])

    def test_legacy_report_votes_are_isolated_from_new_trials(self):
        legacy_path = self.directory / "legacy.db"
        with closing(sqlite3.connect(legacy_path)) as conn, conn:
            conn.executescript("""CREATE TABLE labelled_records (
                scope TEXT, record_id TEXT, label_id TEXT, relevant INTEGER, report_date TEXT,
                PRIMARY KEY(scope, record_id));
                CREATE TABLE report_feedback (id INTEGER PRIMARY KEY, scope TEXT, report_id INTEGER,
                record_key TEXT, relevant INTEGER, record_ids TEXT, report_date TEXT, title TEXT,
                source TEXT, journal TEXT, rules TEXT, created_at TEXT);""")
            conn.executemany("INSERT INTO labelled_records VALUES (?, ?, ?, ?, ?)", [
                (self.scope, "pmid:15", "report-label", 1, "2026-11-11"),
                (self.scope, "doi:15", "report-label", 1, "2026-11-11"),
                (self.scope, "pmid:16", "manual-label", 0, "2026-11-11"),
            ])
            conn.execute("INSERT INTO report_feedback VALUES (1, ?, 20, 'article-token', 1, ?, ?, 'Vote', '', '', '[]', '')",
                         (self.scope, json.dumps(["pmid:15"]), "2026-11-11"))
        store = Store(legacy_path)
        self.assertEqual(store.labels(self.scope), [{"ids": ["pmid:16"], "relevant": False, "date": "2026-11-11"}])
        self.assertEqual(len(store.labels(self.scope, legacy=True)), 2)
        self.assertEqual(store.report_feedback(self.scope, 20), {"article-token": True})
        store.label(self.scope, ["pmid:15", "doi:15"], False, "2026-11-12")
        self.assertIn({"ids": ["doi:15", "pmid:15"], "relevant": False, "date": "2026-11-12"}, store.labels(self.scope))

    def test_model_receives_opted_in_feedback_without_holdout_excerpts(self):
        fixture = {"base_url": "https://model.example.test/v1", "model": "fixture"}
        run = {"id": "a" * 32, "round": 0, "allow_tradeoffs": False, "use_report_feedback": True,
               "report_feedback": [{"source": "pubmed", "relevant": False, "report_date": "2026-11-01", "title": "Earlier vote"},
                                   {"source": "pubmed", "relevant": True, "report_date": "2026-11-19", "title": "Holdout vote"}]}
        development = {"configured": {"status": "ok"}}
        evidence = {"window": {"development_end": "2026-11-15"}, "sources": [
            {"source": "pubmed", "examples": [{"date": "2026-11-01", "details": {"summary": "UI only"}}],
             "windows": {"development": development, "holdout": {"configured": {"status": "empty"}}}},
            {"source": "openalex", "windows": {"development": development,
                                               "holdout": {"configured": {"status": "limited"}}}},
        ]}
        with patch("neurodaily.optimization.ai_summary.load_cfg", return_value=fixture), \
             patch("neurodaily.optimization.ai_summary.api_key", return_value="sample"), \
             patch("neurodaily.optimization.ai_summary._chat_request", return_value={"content": '{"candidates":[]}'}) as model:
            _propose(run, evidence, [], self.base)
            _propose({**run, "use_report_feedback": False}, evidence, [], self.base)
        enabled, disabled = [json.loads(call.args[3][-1]["content"]) for call in model.call_args_list]
        self.assertEqual([item["title"] for item in enabled["report_feedback"]], ["Earlier vote"])
        self.assertEqual({row["label"]: row["count"] for row in enabled["report_preferences_by_source"]},
                         {"starred": 1, "irrelevant": 1})
        self.assertNotIn("details", enabled["source_evidence"][0]["examples"][0])
        self.assertEqual(enabled["available_sources"], ["pubmed"])
        self.assertNotIn("holdout", enabled["source_evidence"][1])
        self.assertEqual((disabled["report_feedback"], disabled["report_preferences_by_source"]), ([], []))

    def test_conversation_scoping_controls_and_label_aliases(self):
        from fastapi import FastAPI

        app = FastAPI()
        app.include_router(router(self.optimizer))
        client = TestClient(app)
        first = client.get("/api/optimization").json()["conversation_id"]
        state = client.post("/api/optimization/messages", json={"text": "Remember my profile"}).json()
        self.assertEqual(state["messages"][0]["text"], "Remember my profile")
        run = state["run"]["id"]
        self.assertEqual(client.post(f"/api/optimization/runs/{run}/cancel").json()["run"]["status"], "cancelled")
        self.assertEqual(client.post(f"/api/optimization/runs/{run}/resume").json()["run"]["status"], "queued")
        second = client.post("/api/optimization/conversations").json()["conversation_id"]
        self.assertNotEqual(first, second)
        self.assertEqual(client.get(f"/api/optimization?conversation_id={first}").json()["run"]["id"], run)
        client.post("/api/optimization/labels", json={"ids": ["doi:a", "pmid:1"], "relevant": True})
        client.post("/api/optimization/labels", json={"ids": ["pmid:1", "title:a"], "relevant": False})
        labels = self.store.labels(self.scope)
        self.assertEqual(labels, [{"ids": ["doi:a", "pmid:1", "title:a"], "relevant": False}])
        self.base.profile = "other"
        self.base.save(str(self.path))
        self.assertEqual(client.get(f"/api/optimization?conversation_id={first}").status_code, 404)
        self.assertEqual(client.post(f"/api/optimization/runs/{run}/resume").status_code, 404)
        self.assertFalse(self.store.labels(self.optimizer.current()[0]))
        self.assertEqual(client.post("/api/optimization/messages", json={"text": "Use AI"}).status_code, 200)

    def test_tradeoff_requires_permission_and_incomplete_trial_is_ineligible(self):
        strict = {"id": "strict", **result(0.75, 2)}
        trade = {"id": "trade", **result(1, 3, errors=2)}
        incomplete = {"id": "incomplete", **result(1, 8, errors=0), "eligible": False}
        self.assertEqual([row["id"] for row in pareto([strict, trade, incomplete], allow_tradeoffs=False)], ["strict"])
        self.assertEqual([row["id"] for row in pareto([strict, trade, incomplete], allow_tradeoffs=True)],
                         ["strict", "trade"])

    @unittest.skipUnless(importlib.util.find_spec("langgraph"), "LangGraph dependencies unavailable")
    def test_native_langgraph_checkpoint_interrupt_and_resume(self):
        from langgraph.checkpoint.sqlite import SqliteSaver

        run_id = self.optimizer.launch("Find cortex articles", rounds=2)["id"]
        original = self.optimizer._step

        def stop_after_capture(scope, identifier, stop):
            original(scope, identifier, stop)
            stop.set()

        with self.fake_trials() as (model, _):
            with patch.object(self.optimizer, "_step", side_effect=stop_after_capture):
                self.optimizer.tick(Event())
            self.assertEqual(self.store.get(self.scope, run_id)["stage"], "propose")
            Optimizer(str(self.path), Store(self.store.path)).tick(Event())
            state = self.store.get(self.scope, run_id)
            self.assertEqual(state["status"], "review")
            self.assertEqual(model.call_count, 2)

        graph_path = self.store.path.with_suffix(".checkpoints.db")
        configuration = {"configurable": {"thread_id": run_id}}
        with SqliteSaver.from_conn_string(str(graph_path)) as saver:
            self.assertIsNotNone(saver.get_tuple(configuration))
        self.optimizer.command(run_id, "accept", state["candidates"][0]["id"])
        self.optimizer.tick(Event())
        self.assertEqual(self.store.get(self.scope, run_id)["status"], "applied")
