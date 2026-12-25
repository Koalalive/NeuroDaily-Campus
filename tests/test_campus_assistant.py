import asyncio
from collections import OrderedDict
from datetime import date, datetime, timedelta
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, patch
from urllib.parse import quote

import httpx
from fastapi import HTTPException

from campus_assistant_acceptance import load_cases, verify_download
from neurodaily import campus_schedule
from neurodaily.assistant_review import compare_trial
from neurodaily.campus import create_campus_app
from neurodaily.config import Config, DEFAULT_CONFIG
from neurodaily.models import Item
from neurodaily.optimization_evidence import _safe_row
from neurodaily.profile_exchange import import_profile
from neurodaily.search import compile_search
from neurodaily.sources import conferences


SOURCE = Path(__file__).resolve().parents[1] / "deploy" / "campus" / "assistant" / "engine_app.py"
SPEC = importlib.util.spec_from_file_location("deployed_campus_assistant", SOURCE)
assistant = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(assistant)
ORIGIN = "http://127.0.0.1:18201"
OWNER = "local-" + "1" * 32
SECOND = "local-" + "2" * 32


class AssistantReviewTrialTests(unittest.TestCase):
    def test_bundled_profile_validators_match_pins_and_accept_saved_examples(self):
        # Test the packaged rules with fixture data only. Server validation
        # continues to require the separate Linux sandbox.
        with TemporaryDirectory() as directory:
            draft = Path(directory) / "draft.json"
            for relative, digest in assistant.RULES.values():
                script = SOURCE.parent / "skills" / relative
                self.assertEqual(hashlib.sha256(script.read_bytes()).hexdigest(), digest)
                for case in load_cases():
                    with self.subTest(script=script.name, topic=case["id"]):
                        document = {"format": "neurodaily.profile", "version": 1, "config": case["reference"]}
                        normalized = assistant._validate_for_campus(document)
                        draft.write_text(json.dumps(normalized, ensure_ascii=False), encoding="utf-8")
                        result = subprocess.run([sys.executable, "-IB", str(script), str(draft), "--json"],
                                                capture_output=True, timeout=8)
                        findings = json.loads(result.stdout)
                        self.assertEqual(result.returncode, 0, findings["errors"])
                        self.assertTrue(findings["ok"])

    def test_common_capture_replays_manual_and_daily_windows_separately(self):
        before = DEFAULT_CONFIG()
        before.sources = {name: {"enabled": name == "pubmed"} for name in before.sources}
        before.search = {}
        before.global_keywords = ["memory"]
        before.disciplines[0].keywords = ["memory"]
        before.windows.update(manual_paper_hours=24, daily_paper_hours=36)
        candidate = Config.from_dict(before.to_dict())
        candidate.windows.update(manual_paper_hours=168, daily_paper_hours=240)
        row = _safe_row(Item(title="Memory and attention", kind="paper", source="pubmed", date="2026-12-08",
                             url="https://pubmed.ncbi.nlm.nih.gov/10000/"))
        with patch("neurodaily.assistant_review._fetch", return_value=([row], {"status": "ok"})) as fetch:
            result = compare_trial(before, candidate, date(2026, 12, 12))
        self.assertEqual((result["before"], result["after"], result["added"]), (0, 1, 1))
        self.assertEqual((result["daily"]["before"], result["daily"]["after"]), (0, 1))
        self.assertEqual(fetch.call_args_list[0].args[1:], fetch.call_args_list[1].args[1:])
        self.assertTrue(result["limited_window"])
        self.assertTrue(result["incomplete"])


class CampusAssistantTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.drafts = self.root / "drafts"
        patches = (
            patch.object(assistant, "DRAFT_ROOT", self.drafts),
            patch.object(assistant, "_sessions", OrderedDict()),
            patch.object(assistant, "_active", set()),
        )
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=assistant.app),
                                        base_url="http://assistant", headers={"X-NeuroDaily-Workspace": OWNER})
        self.addAsyncCleanup(self.client.aclose)

    @staticmethod
    def document(profile="脑机接口"):
        return {"format": "neurodaily.profile", "version": 1, "config": {
            "profile": profile,
            "disciplines": [{"name": "BCI", "keywords": ["brain-computer interface"]}],
            "global_keywords": ["brain-computer interface"],
            "sources": {"pubmed": {"enabled": True, "max_results": 20, "query": "brain-computer interface"}},
            "search": {"authors": ["Jane Example"], "author_mode": "intersect",
                       "sets": {"1": '"brain-computer interface"'}, "query": "#1"},
            "windows": {"manual_paper_hours": 72}, "journals": [], "policy_feeds": [],
        }}

    def seed(self, profile="脑机接口", owner=OWNER):
        _, revision = assistant.read_draft(owner)
        candidate = assistant._validate_for_campus(self.document(profile))
        assistant.write_draft(owner, revision, candidate)
        return candidate

    async def session(self):
        return (await self.client.post("/assistant/api/session")).json()["id"]

    async def generation_result(self, client=None):
        client = client or self.client
        async def poll():
            while True:
                response = await client.get("/assistant/api/generation")
                self.assertEqual(response.status_code, 200)
                job = response.json()
                if job["state"] != "running":
                    return job
                await asyncio.sleep(.01)

        return await asyncio.wait_for(poll(), timeout=3)

    async def send(self, sid, text="确认配置"):
        response = await self.client.post(f"/assistant/api/session/{sid}/stream", json={"text": text})
        self.assertEqual(response.status_code, 200, response.text)
        return [json.loads(line[5:]) for line in response.text.splitlines() if line.startswith("data:")]

    @staticmethod
    def model_tool(kind, arguments):
        return {"role": "assistant", "content": None, "tool_calls": [{
            "id": "call_fixture", "type": "function",
            "function": {"name": kind, "arguments": json.dumps(arguments, ensure_ascii=False)},
        }]}

    async def test_new_neuroscience_profile_fills_all_five_sections_before_validation(self):
        seed = {
            "profile": "脑机接口动态",
            "disciplines": [{"name": "脑机接口", "keywords": ["脑机接口", "brain-computer interface"]}],
            "journals": [{"name": "Neuron", "tags": ["实验室重点"]}],
        }
        payload = {"id": "b" * 36, "text": "我只想关注脑机接口相关研究，给我生成一份用于每天追踪的配置。"}
        with (patch.object(assistant, "_model", return_value=self.model_tool("check_topic_profile", {"candidate": seed})) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as check):
            response = await self.client.post("/assistant/api/generation", json=payload)
            self.assertEqual(response.status_code, 202)
            job = await self.generation_result()
        self.assertTrue(model.await_args.kwargs["topic_seed"])
        self.assertEqual(job["state"], "ready", job)
        download = await self.client.get("/assistant/api/draft/proposal/export",
                                         headers={"If-Match": '"' + job["proposal_id"] + '"'})
        self.assertEqual(download.status_code, 200)
        self.assertEqual(download.json(), check.call_args.args[1])
        cfg, _ = import_profile(download.json(), DEFAULT_CONFIG())
        sections = {"pubmed", "europe_pmc", "openalex", "arxiv", "biorxiv", "trials", "google_news_zh", "gdelt",
                    "policy", "fda_drugs", "fda_devices", "conferences"}
        for key in sections:
            self.assertTrue(cfg.source_opts(key)["enabled"], key)
            self.assertGreater(cfg.source_opts(key)["max_results"], 0, key)
        self.assertTrue(cfg.source_opts("journal")["enabled"])
        journals = {journal.name: journal for journal in cfg.journals}
        self.assertGreaterEqual(len(journals), 30)
        self.assertEqual(journals["Neuron"].tags, ["实验室重点"])
        self.assertTrue(journals["Neuron"].rss)
        self.assertIn("Journal of Neural Engineering", journals)
        self.assertIn("IEEE Transactions on Neural Systems and Rehabilitation Engineering", journals)
        self.assertEqual(compile_search(cfg.search, cfg.journals).journal_mode, "prefer")
        self.assertNotIn(journals["Neuron"].rss, cfg.policy_feeds)
        self.assertIn("https://news.mit.edu/rss/topic/neuroscience-neurology-and-cognitive-sciences", cfg.policy_feeds)
        coverage = (await self.client.get("/assistant/api/draft")).json()["proposal"]["coverage"]
        self.assertEqual(set(coverage["journals"]), journals.keys())
        self.assertIn("MIT 神经科学新闻", coverage["news"])
        self.assertIn("GDELT 全球新闻", coverage["news"])
        self.assertEqual(set(cfg.search["rules"]), {"trial", "news", "policy"})
        self.assertIn("brain-computer interface", cfg.search["query"])
        self.assertIn("脑机接口", cfg.source_opts("google_news_zh")["query"])
        self.assertIn("brain-computer interface", cfg.source_opts("fda_devices")["filter_keywords"])
        self.assertEqual(cfg.source_opts("conferences")["query"], "neuro")
        self.assertEqual(set(cfg.windows.values()), {36})

    async def test_other_topics_get_five_sections_without_neuroscience_keywords(self):
        sparse = {"format": "neurodaily.profile", "version": 1, "config": {
            "profile": "房颤远程监测",
            "disciplines": [{"name": "房颤", "keywords": ["房颤", "atrial fibrillation"]}],
        }}
        model_reply = self.model_tool("check_topic_profile", {"candidate": sparse})
        with (patch.object(assistant, "_model", return_value=model_reply),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            response = await self.client.post("/assistant/api/generation", json={
                "id": "d" * 36, "text": "生成一份房颤远程监测的日常追踪配置。",
            })
            self.assertEqual(response.status_code, 202)
            job = await self.generation_result()
        self.assertEqual(job["state"], "ready", job)
        downloaded = await self.client.get("/assistant/api/draft/proposal/export",
                                            headers={"If-Match": '"' + job["proposal_id"] + '"'})
        profile, _ = import_profile(downloaded.json(), DEFAULT_CONFIG())
        self.assertEqual(set(profile.global_keywords), {"房颤", "atrial fibrillation"})
        self.assertFalse(profile.source_opts("nih_brain")["enabled"])
        self.assertTrue(profile.source_opts("conferences")["enabled"])
        self.assertIn("atrial fibrillation", profile.source_opts("conferences")["filter_keywords"])
        self.assertIn("atrial fibrillation", profile.source_opts("fda_drugs")["filter_keywords"])
        self.assertFalse(any("nature.com/subjects/neuroscience" in url for url in profile.policy_feeds))
        self.assertIn("Heart Rhythm", {journal.name for journal in profile.journals})
        self.assertEqual(profile.sources["policy"]["feed_kinds"]["https://newsroom.heart.org/cats/heart_news.xml"], "news")

        class Catalog:
            def joinpath(self, *_parts):
                return self

            def read_text(self, **_kwargs):
                return json.dumps([
                    {"name": "Atrial Fibrillation Symposium", "start": "2026-12-20", "end": "2026-12-22"},
                    {"name": "Unrelated Conference", "full": "Neurology meeting", "start": "2026-12-20", "end": "2026-12-22"},
                ])

        profile.sources["conferences"]["retrieval_date_range"] = ("2026-12-10", "2026-12-13")
        with patch.object(conferences, "files", return_value=Catalog()):
            self.assertEqual([item.title for item in conferences.fetch(profile)], ["Atrial Fibrillation Symposium"])

    async def test_repair_adds_journals_and_news_but_honors_single_source_exclusion(self):
        self.seed()
        sparse = self.document()
        original_query = sparse["config"].pop("search")["query"]
        sparse["config"].pop("windows")
        with (patch.object(assistant, "_model", return_value=self.model_tool("check_topic_profile", {"candidate": sparse})),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            await self.client.post("/assistant/api/generation", json={
                "id": "c" * 36, "text": "刚才没有期刊、新闻源，补上相关来源，不要 GDELT 和临床试验。",
            })
            job = await self.generation_result()
        self.assertEqual(job["state"], "ready", job)
        downloaded = await self.client.get("/assistant/api/draft/proposal/export",
                                           headers={"If-Match": '"' + job["proposal_id"] + '"'})
        profile, _ = import_profile(downloaded.json(), DEFAULT_CONFIG())
        self.assertEqual(profile.search["query"], original_query)
        self.assertEqual(profile.windows["manual_paper_hours"], 72)
        self.assertFalse(profile.sources["gdelt"]["enabled"])
        self.assertFalse(profile.sources["trials"]["enabled"])
        self.assertTrue(profile.sources["google_news_zh"]["enabled"])
        self.assertTrue(profile.sources["conferences"]["enabled"])
        self.assertIn("Journal of Neural Engineering", {journal.name for journal in profile.journals})

    async def test_latest_source_instruction_wins_without_losing_other_exclusions(self):
        response = self.model_tool("check_topic_profile", {"candidate": self.document()})
        with (patch.object(assistant, "_model", return_value=response),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            for index, (text, expected) in enumerate((
                ("脑机接口，生成五类来源，不要 GDELT 和临床试验。", False),
                ("请补齐五类来源，重新启用临床试验。", True),
                ("五类来源，之前恢复的临床试验现在不要了，关闭临床试验。", False),
            )):
                task = await self.client.post("/assistant/api/generation", json={"id": f"{index:036x}", "text": text})
                self.assertEqual(task.status_code, 202)
                job = await self.generation_result()
                self.assertEqual(job["state"], "ready", job)
                sources = assistant._sessions[OWNER].proposal.document["config"]["sources"]
                self.assertFalse(sources["gdelt"]["enabled"])
                self.assertEqual(sources["trials"]["enabled"], expected)

    async def test_generation_repairs_a_missing_specialist_journal_before_download(self):
        seed = {"profile": "materials", "disciplines": [{"name": "材料科学", "keywords": ["materials science"]}]}
        corrected = {**seed, "journals": [{"name": "Nature Materials"}]}
        replies = [self.model_tool("check_topic_profile", {"candidate": item}) for item in (seed, corrected)]
        with (patch.object(assistant, "_model", new_callable=AsyncMock, side_effect=replies) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            await self.client.post("/assistant/api/generation", json={"id": "d" * 36, "text": "生成材料科学的检索配置。"})
            job = await self.generation_result()
        self.assertEqual(job["state"], "ready", job)
        self.assertEqual(model.await_count, 2)
        self.assertIn("专业期刊", model.await_args.args[0][-1]["content"])
        result = await self.client.get("/assistant/api/draft/proposal/export",
                                       headers={"If-Match": '"' + job["proposal_id"] + '"'})
        self.assertEqual(result.status_code, 200)
        imported, _ = import_profile(result.json(), DEFAULT_CONFIG())
        self.assertEqual([journal.name for journal in imported.journals], ["Nature Materials"])
        self.assertFalse(imported.source_opts("nih_brain")["enabled"])

    async def test_long_generation_inputs_download_and_preserve_semantics(self):
        for index, case in enumerate(load_cases(), start=1):
            with self.subTest(case=case["id"]):
                request = {"id": f"{index:036x}", "text": case["prompt"]}
                reference = {"format": "neurodaily.profile", "version": 1, "config": case["reference"]}
                self.assertGreaterEqual(len(re.findall(r"[\u4e00-\u9fff]", request["text"])), 200)
                with (patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}),
                      patch.object(assistant, "_model", new_callable=AsyncMock) as model):
                    model.return_value = self.model_tool(case["tool"], {"candidate": reference})
                    self.assertEqual((await self.client.post("/assistant/api/generation", json=request)).status_code, 202)
                    job = await self.generation_result()
                    self.assertEqual(job["state"], "ready", job)
                    self.assertEqual(model.await_args.args[0][-1]["content"], case["prompt"])
                    headers = {"If-Match": '"' + job["proposal_id"] + '"'}
                    download = await self.client.get("/assistant/api/draft/proposal/export", headers=headers)
                    self.assertEqual(download.status_code, 200)
                    self.assertIn(".config.json", download.headers["Content-Disposition"])
                    previous = download.json()
                    verify_download(case, previous)

                    if case.get("revision_prompt"):
                        req = {"id": f"{index + 16:036x}", "text": case["revision_prompt"]}
                        self.assertGreaterEqual(len(re.findall(r"[\u4e00-\u9fff]", req["text"])), 200)
                        updated = {**previous, "config": {
                            **previous["config"], "windows": {**previous["config"]["windows"], "manual_paper_hours": 96},
                        }}
                        model.return_value = self.model_tool(case["tool"], {"candidate": updated})
                        self.assertEqual((await self.client.post("/assistant/api/generation", json=req)).status_code, 202)
                        second = await self.generation_result()
                        self.assertEqual(second["state"], "ready", second)
                        self.assertIn(case["title"], model.await_args.args[0][-2]["content"])
                        self.assertNotEqual(second["proposal_id"], job["proposal_id"])
                        self.assertEqual((await self.client.get("/assistant/api/draft/proposal/export",
                                                                 headers=headers)).status_code, 404)
                        new_headers = {"If-Match": '"' + second["proposal_id"] + '"'}
                        revised = await self.client.get("/assistant/api/draft/proposal/export", headers=new_headers)
                        self.assertEqual(revised.status_code, 200)
                        verify_download(case, revised.json(), previous=previous)
                self.assertEqual(assistant.read_draft(OWNER), (None, None))
                self.assertEqual((await self.client.post("/assistant/api/end",
                    headers={"X-NeuroDaily-Assistant": "1"})).status_code, 200)

    def test_latin_term_matches_next_to_chinese_but_not_inside_latin_word(self):
        plan = compile_search({"query": "TI=EEG"})
        self.assertEqual(plan.match(Item("基于EEG的运动想象分析")).status, "match")
        self.assertEqual(plan.match(Item("基于sEEG的运动想象分析")).status, "miss")

    async def test_omitted_subscriptions_do_not_inherit_neuroscience_feeds_or_journals(self):
        case = load_cases()[0]
        config = {key: value for key, value in case["reference"].items() if key not in {"journals", "policy_feeds"}}
        payload = {"format": "neurodaily.profile", "version": 1, "config": config}
        with (patch.object(assistant, "_model", return_value=self.model_tool(case["tool"], {"candidate": payload})),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            task = await self.client.post("/assistant/api/generation", json={"id": "a" * 36, "text": case["prompt"]})
            self.assertEqual(task.status_code, 202)
            job = await self.generation_result()
        self.assertEqual(job["state"], "ready", job)
        download = await self.client.get("/assistant/api/draft/proposal/export",
                                           headers={"If-Match": '"' + job["proposal_id"] + '"'})
        verify_download(case, download.json())

    async def test_consumer_gets_one_importable_json_after_repeated_invalid_outputs_and_rate_limit(self):
        request = {"id": "0" * 36, "text": (
            "帮我做一份心力衰竭与心肌病的检索配置，只启用 PubMed 和临床试验。"
            "论文排除病例报告，时间窗沿用默认。我要可以导入的 JSON。"
        )}
        invalid = self.document()
        invalid["config"]["search"]["query"] = "UNKNOWN=cardiology"
        correct = self.document("心衰与心肌病")
        correct["config"].update(
            disciplines=[{"name": "心血管研究", "keywords": ["heart failure", "cardiomyopathy"]}],
            global_keywords=["heart failure", "cardiomyopathy"],
            sources={"pubmed": {"enabled": True}, "trials": {"enabled": True}},
            search={"query": '(TS=heart failure OR TS=cardiomyopathy) AND NOT TI="case report"',
                    "rules": {"trial": "TS=heart failure OR TS=cardiomyopathy"}},
        )
        correct["config"].pop("windows")
        invalid_reply = self.model_tool("check_topic_profile", {"candidate": invalid})
        replies = [
            {"role": "assistant", "content": "下面是一些建议"},
            *[invalid_reply] * 4,
            HTTPException(429, "模型限流", headers={"Retry-After": "37"}),
            self.model_tool("check_topic_profile", {"candidate": correct}),
        ]
        mock_validation = {"errors": [], "warnings": []}
        with (patch.object(assistant, "_model", new_callable=AsyncMock, side_effect=replies) as model,
              patch.object(assistant, "_generation_pause", new_callable=AsyncMock) as pause,
              patch.object(assistant, "validate_profile", return_value=mock_validation)):
            response = await self.client.post("/assistant/api/generation", json=request)
            self.assertEqual(response.status_code, 202)
            self.assertEqual(response.json()["state"], "running")
            result = await self.generation_result()
            self.assertEqual((await self.client.post("/assistant/api/generation", json=request)).json(), result)
        self.assertEqual(result["state"], "ready")
        self.assertEqual(model.await_count, len(replies))
        self.assertIn(37, [call.args[1] for call in pause.await_args_list])
        self.assertEqual(assistant.read_draft(OWNER), (None, None))
        headers = {"If-Match": '"' + result["proposal_id"] + '"'}
        url = "/assistant/api/draft/proposal/export"
        downloaded = await self.client.get(url, headers=headers)
        self.assertEqual(downloaded.status_code, 200)
        self.assertIn('attachment;', downloaded.headers["Content-Disposition"])
        self.assertIn(".config.json", downloaded.headers["Content-Disposition"])
        self.assertEqual((await self.client.get(url, headers={**headers, "X-NeuroDaily-Workspace": SECOND})).status_code, 404)
        profile, _ = import_profile(downloaded.json(), DEFAULT_CONFIG())
        self.assertEqual(profile.profile, "心衰与心肌病")
        self.assertEqual(set(profile.windows.values()), {36})
        query = compile_search(profile.search)
        self.assertEqual(query.match(Item("Management of heart failure", kind="paper")).status, "match")
        self.assertEqual(query.match(Item("A case report of cardiomyopathy", kind="paper")).status, "miss")
        self.assertEqual({key for key, opts in profile.sources.items() if opts.get("enabled")}, {"pubmed", "trials"})

    async def test_verified_proposal_survives_service_restart_until_discarded(self):
        request = {"id": "6" * 36, "text": "只查 PubMed，生成一份检索配置。"}
        reply = self.model_tool("check_topic_profile", {"candidate": self.document("Restart fixture")})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            self.assertEqual((await self.client.post("/assistant/api/generation", json=request)).status_code, 202)
            finished = await self.generation_result()
        self.assertEqual(finished["state"], "ready")
        url = "/assistant/api/draft/proposal/export"
        headers = {"If-Match": '"' + finished["proposal_id"] + '"'}
        before = await self.client.get(url, headers=headers)
        self.assertEqual(before.status_code, 200)
        assistant._sessions.clear()
        restored = await self.client.get(url, headers=headers)
        self.assertEqual(restored.status_code, 200)
        self.assertEqual(restored.json(), before.json())
        self.assertEqual((await self.client.get("/assistant/api/generation")).json(), finished)
        card = (await self.client.get("/assistant/api/draft")).json()["proposal"]
        discarded = await self.client.post("/assistant/api/draft/proposal/discard", json={
            "proposal_id": card["id"], "revision": card["revision"], "confirmed": card["required"],
        })
        self.assertEqual(discarded.status_code, 200)
        assistant._sessions.clear()
        self.assertEqual((await self.client.get(url, headers=headers)).status_code, 404)

    async def test_interrupted_generation_resumes_once_on_reconnect(self):
        request = {"id": "7" * 36, "text": "只查 PubMed，生成一份检索配置。"}
        reply = self.model_tool("check_topic_profile", {"candidate": self.document("Resume fixture")})
        async def interrupted(*args, **kwargs):
            await asyncio.Future()
        with patch.object(assistant, "_model", side_effect=interrupted):
            self.assertEqual((await self.client.post("/assistant/api/generation", json=request)).status_code, 202)
            running = assistant._sessions[OWNER].generation.task
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
        assistant._sessions.clear()
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            states = await asyncio.gather(*[self.client.get("/assistant/api/generation") for _ in range(3)])
            self.assertTrue(all(response.json()["id"] == request["id"] for response in states))
            self.assertEqual((await self.generation_result())["state"], "ready")
            model.assert_awaited_once()

    async def test_campus_consumer_can_reconnect_and_download_scholar_json(self):
        data = self.root / "generation-facade"
        with patch.dict("os.environ", {"NEURODAILY_ASSISTANT_SOCKET": "/private-fixture.sock"}):
            app = create_campus_app(data, ORIGIN, local_auth=True)
        started, release = asyncio.Event(), asyncio.Event()
        document = self.document("实验室学者追踪")
        document["config"]["search"] = {"authors": ["Jane Example"], "author_mode": "track"}
        document["config"]["sources"] = {"pubmed": {"enabled": True}}

        async def model(messages, **_):
            self.assertIn("Jane Example", messages[-1]["content"])
            started.set()
            await release.wait()
            return self.model_tool("check_scholar_profile", {"candidate": document})

        prompt = {"id": "1" * 36, "text": "跟踪 Jane Example 的论文，按作者追踪模式，不强制与关键词相交。只查 PubMed。"}
        bridge = httpx.ASGITransport(app=assistant.app)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ORIGIN,
                                     headers={"Origin": ORIGIN}) as campus:
            self.assertEqual((await campus.post("/auth/register", data={
                "username": "reader", "password": "a private fixture passphrase",
            })).status_code, 303)
            before = (await campus.get("/api/config")).json()
            with (patch("neurodaily.campus.httpx.AsyncHTTPTransport", return_value=bridge),
                  patch.object(assistant, "_model", side_effect=model) as model_call,
                  patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as check):
                try:
                    response = await campus.post("/assistant/api/generation", json=prompt)
                    self.assertEqual(response.status_code, 202, response.text)
                    await asyncio.wait_for(started.wait(), timeout=2)
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ORIGIN,
                                                 cookies=campus.cookies, headers={"Origin": ORIGIN}) as reconnected:
                        active = (await reconnected.get("/assistant/api/session/current")).json()["generation"]
                        self.assertEqual(active["id"], prompt["id"])
                        self.assertEqual(active["state"], "running")
                        self.assertEqual((await reconnected.get("/assistant/api/draft/proposal/export")).status_code, 404)
                        release.set()
                        job = await self.generation_result(reconnected)
                        self.assertEqual(job["state"], "ready")
                        download = await reconnected.get("/assistant/api/draft/proposal/export",
                                                         headers={"If-Match": '"' + job["proposal_id"] + '"'})
                        self.assertEqual(download.status_code, 200, download.text)
                finally:
                    release.set()
                self.assertEqual(check.call_args.args[0], "scholar")
                self.assertEqual(model_call.await_count, 1)
            profile, _ = import_profile(download.json(), DEFAULT_CONFIG())
            self.assertEqual(profile.search["authors"], ["Jane Example"])
            self.assertEqual(profile.search["author_mode"], "track")
            self.assertEqual((await campus.get("/api/config")).json(), before)

    async def test_rss_generation_rechecks_after_validator_outage_and_preserves_explicit_window(self):
        document = self.document("科研政策动态")
        document["config"]["sources"] = {"policy": {"enabled": True}}
        document["config"]["search"] = {"rules": {"policy": "TS=research funding"},
                                         "policy_feeds": ["https://example.org/policy.rss"]}
        request = {"id": "2" * 36, "text": "仅订阅这条科研政策 RSS，关注 research funding，手动论文时间窗设为 72 小时。"}
        reply = self.model_tool("check_topic_profile", {"candidate": document})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply) as model,
              patch.object(assistant, "_generation_pause", new_callable=AsyncMock),
              patch.object(assistant, "validate_profile", side_effect=[
                  RuntimeError("temporary checker outage"), {"errors": [], "warnings": []},
              ]) as check):
            self.assertEqual((await self.client.post("/assistant/api/generation", json=request)).status_code, 202)
            job = await self.generation_result()
        self.assertEqual(job["state"], "ready")
        self.assertEqual(model.await_count, 1)
        self.assertEqual(check.call_count, 2)
        downloaded = await self.client.get("/assistant/api/draft/proposal/export",
                                           headers={"If-Match": '"' + job["proposal_id"] + '"'})
        profile, _ = import_profile(downloaded.json(), DEFAULT_CONFIG())
        self.assertEqual(profile.policy_feeds, ["https://example.org/policy.rss"])
        self.assertEqual(profile.search["rules"]["policy"], 'TS="research funding"')
        self.assertEqual(profile.windows["manual_paper_hours"], 72)

    async def test_generation_continues_until_the_owner_cancels_it(self):
        started = asyncio.Event()

        async def model(*_args, **_kwargs):
            started.set()
            await asyncio.Future()

        new = {"id": "3" * 36, "text": "生成脑机接口研究配置 JSON"}
        with patch.object(assistant, "_model", side_effect=model):
            self.assertEqual((await self.client.post("/assistant/api/generation", json=new)).status_code, 202)
            await asyncio.wait_for(started.wait(), timeout=2)
            headers = {"If-Match": '"' + new["id"] + '"'}
            path = "/assistant/api/generation/cancel"
            self.assertEqual((await self.client.post(path, headers={**headers, "X-NeuroDaily-Workspace": SECOND})).status_code, 404)
            self.assertEqual((await self.client.post(path, headers=headers)).status_code, 200)
            job = await self.generation_result()
        self.assertEqual(job["state"], "cancelled")
        self.assertNotIn(OWNER, assistant._active)
        assistant._sessions.clear()
        restored = (await self.client.get("/assistant/api/session/current")).json()
        self.assertEqual(restored["generation"], job)

    async def test_discussion_uses_the_unapproved_proposal_as_context(self):
        self.seed("Old saved draft")
        session = await self.session()
        reply = self.model_tool("check_topic_profile", {"candidate": self.document("Latest pending proposal")})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            response = await self.client.post("/assistant/api/generation", json={
                "id": "4" * 36, "text": "Create a customized research profile",
            })
            self.assertEqual(response.status_code, 202)
            self.assertEqual((await self.generation_result())["state"], "ready")
            model.return_value = {"content": "The pending configuration includes a title query."}
            events = await self.send(session, "Explain the current proposal")
        self.assertTrue(events[-1]["done"])
        context = model.await_args.args[0]
        self.assertIn('Latest pending proposal', context[-2]["content"])
        self.assertNotIn('Old saved draft', context[-2]["content"])
        self.assertEqual(assistant.read_draft(OWNER)[0]["config"]["profile"], "Old saved draft")

    async def test_topic_generation_keeps_default_windows_without_custom_tool_arguments(self):
        topic = self.document("失语康复")["config"]
        seed = {field: topic[field] for field in ("profile", "disciplines", "global_keywords")}
        seed["journals"] = [{"name": "Journal of Neural Engineering"}]
        generation = {"id": "5" * 36, "text": "追踪卒中后语言康复和脑机接口，时间窗按系统默认。"}
        reply = self.model_tool("check_topic_profile", {"candidate": seed})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            self.assertEqual((await self.client.post("/assistant/api/generation", json=generation)).status_code, 202)
            job = await self.generation_result()
        self.assertEqual(job["state"], "ready")
        self.assertTrue(model.await_args.kwargs["topic_seed"])
        exported = await self.client.get("/assistant/api/draft/proposal/export",
                                         headers={"If-Match": '"' + job["proposal_id"] + '"'})
        config, _ = import_profile(exported.json(), DEFAULT_CONFIG())
        self.assertEqual(set(config.windows.values()), {36})

    async def test_only_one_draft_is_visible_and_end_keeps_it(self):
        expected = self.seed()
        owner_directory = self.drafts / OWNER
        self.assertEqual({path.name for path in owner_directory.iterdir()}, {"draft.json"})
        (owner_directory / "legacy.profile.json").write_text("{}", encoding="utf-8")
        self.assertEqual((await self.client.get("/assistant/api/draft")).json()["draft"]["name"], "脑机接口")
        response = await self.client.get("/assistant/api/export")
        self.assertEqual(response.json(), expected)
        self.assertIn("filename*=UTF-8''" + quote("脑机接口.config.json"), response.headers["Content-Disposition"])
        self.assertEqual((await self.client.get("/assistant/api/files")).status_code, 404)
        self.assertEqual((await self.client.post("/assistant/api/end")).status_code, 403)
        self.assertEqual((await self.client.post("/assistant/api/end",
                                               headers={"X-NeuroDaily-Assistant": "1"})).status_code, 200)
        self.assertEqual((await self.client.get("/assistant/api/export")).json(), expected)
        self.assertFalse(expected["config"]["sources"]["arxiv"]["enabled"])
        self.assertFalse(expected["config"]["sources"]["biorxiv"]["enabled"])
        self.assertEqual(expected["config"]["search"]["authors"], ["Jane Example"])
        self.assertEqual(expected["config"]["windows"]["manual_paper_hours"], 72)

    async def test_approved_tools_work_and_refresh_restores_private_session(self):
        sid = await self.session()
        for name, kind in (("check_topic_profile", "topic"), ("check_scholar_profile", "scholar")):
            proposal = self.model_tool(name, {"candidate": self.document(kind)})
            with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=proposal) as model,
                  patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as verify):
                events = await self.send(sid)
            self.assertTrue(events[-1]["done"])
            self.assertTrue(events[-1]["proposal_pending"])
            status = (await self.client.get("/assistant/api/draft")).json()
            self.assertNotEqual(status["draft"] and status["draft"]["name"], kind)
            proposal = status["proposal"]
            accepted = await self.client.post("/assistant/api/draft/proposal/approve", json={
                "proposal_id": proposal["id"], "revision": proposal["revision"], "confirmed": proposal["required"],
            })
            self.assertEqual(accepted.status_code, 200, accepted.text)
            self.assertEqual(verify.call_args.args[0], kind)
            self.assertEqual(model.call_count, 1)
            self.assertTrue(model.call_args.kwargs["tools"])
        current = await self.client.get("/assistant/api/session/current")
        self.assertEqual(current.json()["session"]["id"], sid)
        self.assertEqual(current.json()["messages"][-1],
                         {"role": "assistant", "text": "配置通过核查，可以审阅这份修改建议。"})
        self.assertEqual(current.headers["Cache-Control"], "private, no-store")
        other = {"X-NeuroDaily-Workspace": SECOND}
        self.assertEqual((await self.client.get("/assistant/api/session/current", headers=other)).json(),
                         {"session": None, "messages": []})
        self.assertEqual((await self.client.get("/assistant/api/export", headers=other)).status_code, 404)
        self.assertEqual((await self.client.post(f"/assistant/api/session/{sid}/stream",
                                                 headers=other, json={"text": "普通测试"})).status_code, 404)
        self.assertEqual((await self.client.get("/assistant/api/draft",
                                                headers={"X-NeuroDaily-Workspace": "invalid"})).status_code, 401)

    async def test_invalid_campus_fields_are_repaired_without_asking_user_for_schema(self):
        sid = await self.session()
        invalid = self.document()
        invalid["config"]["sources"] = {"imagined_conferences": {"enabled": True}}
        corrected = self.document()
        corrected["config"].pop("windows")
        snapshots = []
        results = iter([
            self.model_tool("check_topic_profile", {"candidate": invalid}),
            self.model_tool("check_topic_profile", {"candidate": corrected}),
        ])

        async def model(messages, *, tools=False, **_):
            self.assertTrue(tools)
            snapshots.append(list(messages))
            return next(results)

        with (patch.object(assistant, "_model", side_effect=model),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            events = await self.send(sid)
        self.assertIn("36 小时", snapshots[0][0]["content"])
        self.assertIn("imagined_conferences", snapshots[1][-1]["content"])
        self.assertTrue(events[-1]["proposal_pending"])
        self.assertIn("已自动修正", events[-1]["reply"])
        self.assertEqual(assistant.read_draft(OWNER), (None, None))
        proposal = assistant._sessions[OWNER].proposal
        self.assertEqual(set(proposal.document["config"]["windows"].values()), {36})

    async def test_misplaced_policy_feeds_pass_with_one_model_call(self):
        sid = await self.session()
        document = self.document()
        feeds = ["https://example.org/policy.rss"]
        document["config"]["sources"]["policy"] = {"enabled": True}
        document["config"]["search"]["policy_feeds"] = feeds
        proposal = self.model_tool("check_topic_profile", {"candidate": document})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=proposal) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as verify):
            events = await self.send(sid)
        self.assertTrue(events[-1].get("proposal_pending"), events[-1])
        self.assertEqual(model.await_count, 1)
        checked = verify.call_args.args[1]["config"]
        self.assertEqual(checked["policy_feeds"], feeds)
        self.assertNotIn("policy_feeds", checked["search"])
        self.assertEqual(checked["search"]["query"], "#1")
        candidate = assistant._sessions[OWNER].proposal.document["config"]
        self.assertEqual(candidate["policy_feeds"], feeds)
        self.assertTrue(candidate["sources"]["policy"]["enabled"])
        self.assertEqual(assistant.read_draft(OWNER), (None, None))

    async def test_unquoted_field_phrase_is_fixed_before_offline_check(self):
        sid = await self.session()
        document = self.document()
        document["config"]["search"] = {
            "query": 'TS=congestive heart failure AND NOT TI="case report"',
            "sets": {"1": "SO=Nature Medicine"},
            "rules": {"trial": "TS=heart failure OR TS=cardiomyopathy"},
        }
        reply = self.model_tool("check_topic_profile", {"candidate": document})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as verify):
            events = await self.send(sid)
        self.assertTrue(events[-1].get("proposal_pending"), events[-1])
        self.assertEqual(model.await_count, 1)
        search = verify.call_args.args[1]["config"]["search"]
        self.assertEqual(search["query"], 'TS="congestive heart failure" AND NOT TI="case report"')
        self.assertEqual(search["sets"]["1"], 'SO="Nature Medicine"')
        self.assertEqual(search["rules"]["trial"], 'TS="heart failure" OR TS=cardiomyopathy')

    async def test_repair_continues_after_more_than_one_failure_and_a_text_reply(self):
        sid = await self.session()
        initial, second, corrected = (self.document() for _ in range(3))
        initial["config"]["search"]["query"] = "TS=(cardiology"
        second["config"]["search"]["query"] = "UNKNOWN=cardiology"
        corrected["config"]["search"]["query"] = 'TS="heart failure"'
        snapshots = []
        responses = iter([
            self.model_tool("check_topic_profile", {"candidate": initial}),
            self.model_tool("check_topic_profile", {"candidate": second}),
            {"role": "assistant", "content": "请自己修正检索式"},
            self.model_tool("check_topic_profile", {"candidate": corrected}),
        ])

        async def model(messages, *, tools=False, **_):
            self.assertTrue(tools)
            snapshots.append(list(messages))
            return next(responses)

        with (patch.object(assistant, "_model", side_effect=model),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            events = await self.send(sid)
        self.assertTrue(events[-1].get("proposal_pending"), events[-1])
        self.assertEqual(sum(event.get("done") is True for event in events), 1)
        self.assertFalse(any("error" in event for event in events))
        self.assertEqual(len(snapshots), 4)
        self.assertIn("检索式还缺少条件", snapshots[1][-1]["content"])
        self.assertIn("不支持检索字段 UNKNOWN", snapshots[2][-1]["content"])
        self.assertIn("未提交", snapshots[3][-1]["content"])
        self.assertNotIn("请自己修正检索式", events[-1]["reply"])
        self.assertEqual(assistant._sessions[OWNER].proposal.document["config"]["search"]["query"],
                         corrected["config"]["search"]["query"])

    async def test_repair_budget_stops_repeated_invalid_candidates_without_promoting_them(self):
        sid = await self.session()
        invalid = self.document()
        invalid["config"]["search"]["query"] = "UNKNOWN=cardiology"
        reply = self.model_tool("check_topic_profile", {"candidate": invalid})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, return_value=reply) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []})):
            events = await self.send(sid)
        self.assertEqual(model.await_count, 1 + assistant.MAX_REPAIR_ROUNDS)
        self.assertFalse(events[-1]["proposal_pending"])
        self.assertIn("自动修正", events[-1]["reply"])
        self.assertNotIn("请检查", events[-1]["reply"])
        self.assertIsNone(assistant._sessions[OWNER].proposal)
        self.assertEqual(assistant.read_draft(OWNER), (None, None))

    async def test_conflicting_policy_feed_lists_are_resolved_in_the_same_turn(self):
        sid = await self.session()
        document = self.document()
        document["config"]["policy_feeds"] = ["https://example.org/old.rss"]
        document["config"]["search"]["policy_feeds"] = ["https://example.org/new.rss"]
        corrected = self.document()
        corrected["config"]["policy_feeds"] = ["https://example.org/new.rss"]
        snapshots = []
        replies = iter([self.model_tool("check_topic_profile", {"candidate": candidate})
                        for candidate in (document, corrected)])

        async def model(messages, *, tools=False, **_):
            self.assertTrue(tools)
            snapshots.append(list(messages))
            return next(replies)

        with (patch.object(assistant, "_model", side_effect=model),
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as verify):
            events = await self.send(sid)
        self.assertTrue(events[-1]["proposal_pending"])
        self.assertIn("订阅列表冲突", snapshots[1][-1]["content"])
        verify.assert_called_once()
        config = assistant._sessions[OWNER].proposal.document["config"]
        self.assertEqual(config["policy_feeds"], corrected["config"]["policy_feeds"])

    def test_model_tools_keep_policy_feeds_out_of_search(self):
        for tool in assistant._profile_tools():
            parameters = tool["function"]["parameters"]
            config = parameters["properties"]["candidate"]["properties"]["config"]
            fields = config["properties"]
            self.assertFalse(config["additionalProperties"])
            self.assertEqual(fields["policy_feeds"]["items"]["type"], "string")
            self.assertFalse(fields["search"]["additionalProperties"])
            self.assertNotIn("policy_feeds", fields["search"]["properties"])
            self.assertIn("policy", fields["search"]["properties"]["rules"]["propertyNames"]["enum"])
            for name, schema in fields["windows"]["properties"].items():
                self.assertEqual(schema["maximum"], 365 if name.endswith("_days") else 8760)

    async def test_validated_proposal_survives_campus_model_unavailability_after_check(self):
        sid = await self.session()
        proposal = self.model_tool("check_topic_profile", {"candidate": self.document()})
        with (patch.object(assistant, "_model", new_callable=AsyncMock, side_effect=[
                  proposal, HTTPException(503, "模型繁忙"),
              ]) as model,
              patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": ["建议核对同名作者"]})):
            events = await self.send(sid)
        self.assertTrue(events[-1].get("proposal_pending"))
        self.assertIn("建议核对同名作者", events[-1]["reply"])
        self.assertEqual(model.await_count, 1)
        self.assertEqual(assistant.read_draft(OWNER), (None, None))

    async def test_stream_disconnect_releases_assistant_turn(self):
        sid = await self.session()
        started = asyncio.Event()
        first_receive = True

        async def model(*_args, **_kwargs):
            started.set()
            await asyncio.Future()

        async def receive():
            nonlocal first_receive
            if first_receive:
                first_receive = False
                return {"type": "http.request", "body": b'{"text":"cancel this check"}'}
            await started.wait()
            return {"type": "http.disconnect"}

        async def send(_message):
            pass

        scope = {"type": "http", "asgi": {"spec_version": "2.3"}, "method": "POST", "scheme": "http",
                 "root_path": "", "path": f"/assistant/api/session/{sid}/stream", "query_string": b"",
                 "headers": [(b"x-neurodaily-workspace", OWNER.encode())]}
        with patch.object(assistant, "_model", side_effect=model):
            await asyncio.wait_for(assistant.app(scope, receive, send), timeout=2)
        self.assertNotIn(OWNER, assistant._active)
        self.assertFalse(assistant._sessions[OWNER].busy)

    async def test_disallowed_model_actions_and_rendered_json_have_no_side_effect(self):
        sid = await self.session()
        original = self.seed()
        proposed = self.document("无效改动")
        proposed["config"]["scheduled"] = {"enabled": False}
        with patch.object(assistant, "validate_profile") as validator:
            for name, arguments in (("unregistered_check", {}),
                                    ("check_topic_profile", {"filename": "other.json"}),
                                    ("check_topic_profile", {"candidate": proposed})):
                answer = {"role": "assistant", "content": "请检查草案。"}
                model_result = [self.model_tool(name, arguments)] + [answer] * assistant.MAX_REPAIR_ROUNDS
                with patch.object(assistant, "_model", new_callable=AsyncMock, side_effect=model_result):
                    self.assertFalse((await self.send(sid))[-1].get("proposal_pending"))
            with patch.object(assistant, "_model", return_value={
                "role": "assistant", "content": json.dumps(self.document("显示内容")),
            }):
                self.assertFalse((await self.send(sid))[-1]["proposal_pending"])
            validator.assert_not_called()
        self.assertEqual((await self.client.get("/assistant/api/export")).json(), original)
        self.assertFalse((self.root / "settings.json").exists())
        self.assertEqual({path.name for path in (self.drafts / OWNER).iterdir()}, {"draft.json"})

    async def test_checks_and_stale_versions_keep_draft_unchanged(self):
        original = self.seed()
        snapshot = await self.client.get("/assistant/api/export")
        old_tag = snapshot.headers["ETag"]
        with patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}) as check:
            for kind in ("topic", "scholar"):
                checked = await self.client.post(f"/assistant/api/draft/check/{kind}")
                self.assertEqual(checked.status_code, 200, checked.text)
                self.assertEqual(check.call_args.args[0], kind)
        self.assertEqual((await self.client.get("/assistant/api/export")).json(), original)
        self.seed("更新后的草案")
        with self.assertRaises(HTTPException) as denied:
            assistant.write_draft(OWNER, old_tag.strip('"'), original)
        self.assertEqual(denied.exception.status_code, 409)
        self.assertEqual((await self.client.get("/assistant/api/export",
                                               headers={"If-Match": old_tag})).status_code, 409)

    async def test_invalid_files_and_sandbox_failure_fail_closed(self):
        self.seed()
        target = self.root / "outside.json"
        target.write_text("{}", encoding="utf-8")
        draft = self.drafts / OWNER / "draft.json"
        draft.unlink()
        draft.symlink_to(target)
        response = await self.client.get("/assistant/api/export")
        self.assertEqual(response.status_code, 409)
        self.assertEqual(target.read_text(encoding="utf-8"), "{}")
        draft.unlink()
        self.seed()
        with patch.object(assistant, "sandbox_command", side_effect=RuntimeError):
            response = await self.client.post("/assistant/api/draft/check/topic")
        self.assertEqual(response.status_code, 503)
        self.assertIsNotNone(assistant.read_draft(OWNER)[0])

    async def test_active_turn_is_bounded_and_upstream_failure_is_terminal(self):
        sid = await self.session()
        started, release = asyncio.Event(), asyncio.Event()

        async def unavailable(*args, **kwargs):
            started.set()
            await release.wait()
            raise HTTPException(503, "模型繁忙")

        with patch.object(assistant, "_model", side_effect=unavailable):
            running = asyncio.create_task(self.send(sid))
            try:
                await asyncio.wait_for(started.wait(), timeout=2)
                response = await self.client.post(f"/assistant/api/session/{sid}/stream", json={"text": "另一轮"})
                self.assertEqual(response.status_code, 429)
                self.assertEqual(response.headers["Retry-After"], "3")
                self.assertEqual((await self.client.get("/assistant/api/session/current",
                                                        headers={"X-NeuroDaily-Workspace": SECOND})).status_code, 200)
            finally:
                release.set()
            events = await asyncio.wait_for(running, timeout=2)
        self.assertIn("error", events[-1])
        self.assertFalse(any(event.get("done") for event in events))
        self.assertEqual(assistant.read_draft(OWNER), (None, None))

    async def test_proposal_for_scope_change_requires_exact_confirmation_and_revision(self):
        original = self.seed()
        sid = await self.session()
        document = self.document()
        document["config"]["search"]["query"] = '#1 OR TS=EEG'
        with (patch.object(assistant, "validate_profile", return_value={"errors": [], "warnings": []}),
              patch.object(assistant, "_model", new_callable=AsyncMock, side_effect=[
                  self.model_tool("check_topic_profile", {"candidate": document}),
                  {"role": "assistant", "content": "修改建议已准备好。"},
              ])):
            self.assertTrue((await self.send(sid))[-1]["proposal_pending"])
        current = (await self.client.get("/assistant/api/draft")).json()
        proposal = current["proposal"]
        self.assertIn("search", proposal["required"])
        self.assertEqual((await self.client.get("/assistant/api/export")).json(), original)
        choice = {"proposal_id": proposal["id"], "revision": proposal["revision"], "confirmed": []}
        self.assertEqual((await self.client.post("/assistant/api/draft/proposal/approve", json=choice)).status_code, 422)
        choice["confirmed"] = proposal["required"]
        self.assertEqual((await self.client.post("/assistant/api/draft/proposal/approve", json=choice,
                                                headers={"X-NeuroDaily-Workspace": SECOND})).status_code, 409)
        updated = self.seed("另一窗口已更新的草案")
        self.assertEqual((await self.client.post("/assistant/api/draft/proposal/approve", json=choice)).status_code, 409)
        self.assertEqual((await self.client.get("/assistant/api/export")).json(), updated)

    async def test_formal_review_token_is_private_single_use_and_bound_to_both_versions(self):
        data = self.root / "campus-review"
        with patch.dict("os.environ", {"NEURODAILY_ASSISTANT_SOCKET": "/private-fixture.sock"}):
            app = create_campus_app(data, ORIGIN, local_auth=True)
        trial_result = {"incomplete": True, "before": 10, "after": 7}
        facade = httpx.ASGITransport(app=app)
        async with (
            httpx.AsyncClient(transport=facade, base_url=ORIGIN, headers={"Origin": ORIGIN}) as first,
            httpx.AsyncClient(transport=facade, base_url=ORIGIN, headers={"Origin": ORIGIN}) as other,
        ):
            for browser, name in ((first, "first"), (other, "other")):
                self.assertEqual((await browser.post("/auth/register", data={
                    "username": name, "password": "a private fixture passphrase",
                })).status_code, 303)
                if browser is first:
                    owner, = data.glob("local-*")
            self.seed("需审阅的搜索", owner=owner.name)
            _, revision = assistant.read_draft(owner.name)
            config = (await first.get("/api/config")).json()
            bridge = httpx.ASGITransport(app=assistant.app)
            with (patch("neurodaily.campus.httpx.AsyncHTTPTransport", return_value=bridge),
                  patch("neurodaily.campus.compare_trial", return_value=trial_result) as trial):
                proposal = await first.post("/assistant/api/apply-review", json={"revision": revision})
                self.assertEqual(proposal.status_code, 200, proposal.text)
                metadata = proposal.json()
                self.assertIn("trial_coverage", metadata["required"])
                self.assertEqual(trial.call_count, 1)
                payload = {"review": metadata["review"], "revision": revision, "confirmed": []}
                conditional = {"If-Match": metadata["version"]}
                self.assertEqual((await first.post("/assistant/api/apply", json=payload, headers=conditional)).status_code, 422)
                payload["confirmed"] = metadata["required"]
                self.assertEqual((await other.post("/assistant/api/apply", json=payload, headers=conditional)).status_code, 409)
                self.assertEqual((await first.get("/api/config")).json(), config)
                self.seed("过期版本", owner=owner.name)
                self.assertEqual((await first.post("/assistant/api/apply", json=payload, headers=conditional)).status_code, 409)
                _, revision = assistant.read_draft(owner.name)
                next_review = (await first.post("/assistant/api/apply-review", json={"revision": revision})).json()
                payload = {"review": next_review["review"], "revision": revision, "confirmed": next_review["required"]}
                self.assertEqual((await first.post("/assistant/api/apply", json=payload,
                                                   headers={"If-Match": next_review["version"]})).status_code, 200)
                self.assertEqual((await first.post("/assistant/api/apply", json=payload,
                                                   headers={"If-Match": next_review["version"]})).status_code, 409)
                selected = [row["label"] for row in (await first.get("/api/config/presets")).json() if row["selected"]]
                self.assertEqual(selected, ["过期版本"])

    async def test_assistant_document_uses_same_save_path_as_campus_scheduling(self):
        data = self.root / "campus"
        app = create_campus_app(data, ORIGIN, local_auth=True)
        now = datetime(2026, 12, 11, 7, 59, tzinfo=campus_schedule.CAMPUS_TZ)
        submitted = []

        async def generate(_workspace, settings, *args, **kwargs):
            submitted.append(settings.configuration["global_keywords"])

        with (patch("neurodaily.campus_schedule.campus_now", side_effect=lambda: now),
              patch("neurodaily.campus_schedule.POLL_SECONDS", .02),
              patch("neurodaily.campus._generate_report", side_effect=generate)):
            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ORIGIN,
                                             headers={"Origin": ORIGIN}) as campus:
                    created = await campus.post("/auth/register", data={
                        "username": "fixture", "password": "only a private test password",
                    })
                    self.assertEqual(created.status_code, 303)
                    self.seed()
                    document = (await self.client.get("/assistant/api/export")).json()
                    etag = (await campus.get("/api/config")).headers["ETag"]
                    result = await campus.post("/api/config/import?apply=true", json=document,
                                               headers={"If-Match": etag})
                    self.assertEqual(result.status_code, 200)
                    self.assertTrue(result.json()["applied"])
                    config = (await campus.get("/api/config")).json()
                    self.assertFalse(config["sources"]["arxiv"]["enabled"])
                    self.assertEqual(config["search"]["authors"], ["Jane Example"])
                    now += timedelta(minutes=2)
                    for _ in range(100):
                        if (await campus.get("/api/reports")).json()["status"] == "completed":
                            break
                        await asyncio.sleep(.02)
                    else:
                        self.fail("No scheduled run registered after assistant import")
                    self.assertEqual(submitted, [["brain-computer interface"]])
                    conflict = await campus.post("/api/config/import?apply=true", json=document,
                                                 headers={"If-Match": etag})
                    self.assertEqual(conflict.status_code, 409)

    async def test_applied_assistant_draft_is_a_private_selected_preset(self):
        data = self.root / "saved-presets"
        app = create_campus_app(data, ORIGIN, local_auth=True)
        transport = httpx.ASGITransport(app=app)
        async with (
            httpx.AsyncClient(transport=transport, base_url=ORIGIN, headers={"Origin": ORIGIN}) as owner,
            httpx.AsyncClient(transport=transport, base_url=ORIGIN, headers={"Origin": ORIGIN}) as other,
        ):
            for client, name in ((owner, "owner"), (other, "other")):
                self.assertEqual((await client.post("/auth/register", data={
                    "username": name, "password": "only a private test password",
                })).status_code, 303)
            await owner.put("/api/settings", json={"scheduled": {"enabled": False, "hour": 11}})
            for label in ("脑机接口", "神经重症"):
                self.seed(label)
                draft = (await self.client.get("/assistant/api/export")).json()
                etag = (await owner.get("/api/config")).headers["ETag"]
                preview = await owner.post("/api/config/import?save_preset=true", json=draft)
                self.assertFalse(preview.json()["applied"])
                saved = await owner.post("/api/config/import?apply=true&save_preset=true", json=draft,
                                         headers={"If-Match": etag})
                self.assertEqual(saved.status_code, 200, saved.text)
                rows = (await owner.get("/api/config/presets")).json()
                self.assertEqual([row["label"] for row in rows if row["selected"]], [label])
            self.assertEqual([row["label"] for row in rows if row.get("personal")], ["脑机接口", "神经重症"])
            self.assertFalse(any(row.get("personal") for row in (await other.get("/api/config/presets")).json()))
            prior = next(row["config"] for row in rows if row["label"] == "脑机接口")
            active = (await owner.get("/api/config")).json()
            self.assertEqual(active["scheduled"]["hour"], 11)
            self.assertFalse(active["scheduled"]["enabled"])
            self.assertEqual((await owner.post("/api/config", json={**active, **prior})).status_code, 200)
            self.assertEqual([row["label"] for row in (await owner.get("/api/config/presets")).json()
                              if row["selected"]], ["脑机接口"])
