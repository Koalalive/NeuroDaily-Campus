import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

from neurodaily import config_builder
from neurodaily.config import Config, DEFAULT_CONFIG, DEFAULT_DIRS
from neurodaily.config_revisions import list_revisions
from neurodaily.profile_exchange import import_profile
from neurodaily.config_builder import ConfigBuilder

FAKE_SCHOLAR_COLLECT = "import json,sys\np=sys.argv[sys.argv.index('--out')+1]\njson.dump({'works':[{'title':'x'}],'warnings':[]},open(p,'w'))\n"
FAKE_SCHOLAR_AMBIGUOUS = ("import json,sys\n"
    "p=sys.argv[sys.argv.index('--out')+1]\n"
    "json.dump({'works':[{'title':'x'}],"
    "'warnings':['Author match is ambiguous; pass --orcid or --affiliation.'],"
    "'author_candidates':[{'name':'Nolan Williams','affiliation':'Stanford','orcid':None,'works':10},"
    "{'name':'Nolan Williams','affiliation':'Yale','orcid':'0000-0000-0000-0001','works':5}]},open(p,'w'))\n")
FAKE_SCHOLAR_BUILD = ("import json,sys\n"
    "p=sys.argv[sys.argv.index('--out')+1]\n"
    "json.dump({'format':'neurodaily.profile','version':1,'config':{'journals':[{'name':'Scholar Venue','url':'','rss':'','category':'x'}]}},open(p,'w'))\n")

FAKE_TOPIC = (
    "import json,sys\n"
    "topic=json.load(open(sys.argv[1]))\n"
    "rows=[{'name':j} if isinstance(j,str) else j for j in (topic.get('journals') or [])]\n"
    "p=sys.argv[sys.argv.index('--out')+1]\n"
    "json.dump({'format':'neurodaily.profile','version':1,'config':{"
    "'profile':'fake','disciplines':[{'name':'x','keywords':['y'],'mesh_terms':[],"
    "'arxiv_cats':[],'bio_cats':[],'enabled':True}],'global_keywords':['y'],"
    "'search':{'query':'y','authors':[],'author_mode':'intersect','sets':{},"
    "'journal_mode':'any','journals':[],'sort':'relevance'},"
    "'sources':{'pubmed':{'enabled':True,'max_results':10,'lookback_days':2}},"
    "'windows':{},'policy_feeds':[],'journals':rows}},open(p,'w'))\n"
)


class BuilderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.folders = mock.patch.dict(DEFAULT_DIRS, {"output": str(self.root / "output")})
        self.folders.start()
        self.addCleanup(self.folders.stop)
        topic = self.root / "topic"
        (topic / "scripts").mkdir(parents=True)
        (topic / "scripts" / "build_topic_profile.py").write_text(FAKE_TOPIC, encoding="utf-8")
        scholar = self.root / "scholar"
        (scholar / "scripts").mkdir(parents=True)
        (scholar / "scripts" / "collect_scholar.py").write_text(FAKE_SCHOLAR_COLLECT, encoding="utf-8")
        (scholar / "scripts" / "build_profile.py").write_text(FAKE_SCHOLAR_BUILD, encoding="utf-8")
        self.env = mock.patch.dict("os.environ", {"NEURODAILY_TOPIC_SKILL": str(topic),
                                                  "NEURODAILY_SCHOLAR_SKILL": str(scholar)})
        self.env.start()
        self.ai = mock.patch.multiple(config_builder.ai_summary,
                                      load_cfg=mock.Mock(return_value={}),
                                      api_key=mock.Mock(return_value=""))
        self.ai.start()
        self.builder = ConfigBuilder(str(self.root / "active.json"), retrieve=False)

    def tearDown(self):
        self.ai.stop()
        self.env.stop()
        self.tmp.cleanup()

    def test_conversation_accumulates_spec(self):
        state = self.builder.start()
        cid = state["conversation_id"]
        state = self.builder.message(cid, "我感兴趣的学者是 A、B、C，我兴趣的领域是 D、E、F")
        self.assertEqual(state["spec"]["scholars"], ["A", "B", "C"])
        self.assertEqual(state["spec"]["fields"], ["D", "E", "F"])
        self.assertTrue(state["ready"])

    def test_build_uses_topic_skill_and_authors(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "scholars A, B, C; fields D, E, F")
        result = self.builder.build(cid)
        config = result["profile"]["config"]
        self.assertEqual(config["search"]["authors"], ["A", "B", "C"])
        self.assertEqual(config["search"]["author_mode"], "intersect")
        self.assertGreater(len(config["journals"]), 0)
        self.assertEqual(config["search"]["journal_mode"], "prefer")
        self.assertTrue(config["sources"]["arxiv"]["enabled"])
        self.assertIn("europe_pmc", config["sources"])

    def test_freeform_topic_detected_without_markers(self):
        cid = self.builder.start()["conversation_id"]
        state = self.builder.message(cid, "我想研究脑机接口和神经调控")
        self.assertEqual(state["spec"]["fields"], ["脑机接口", "神经调控"])

    def test_ambiguous_scholar_asks_user(self):
        amb = self.root / "scholar-amb"
        (amb / "scripts").mkdir(parents=True)
        (amb / "scripts" / "collect_scholar.py").write_text(FAKE_SCHOLAR_AMBIGUOUS, encoding="utf-8")
        (amb / "scripts" / "build_profile.py").write_text(FAKE_SCHOLAR_BUILD, encoding="utf-8")
        with mock.patch.dict("os.environ", {"NEURODAILY_SCHOLAR_SKILL": str(amb)}):
            cid = self.builder.start()["conversation_id"]
            self.builder.message(cid, "scholars Nolan Williams; fields neuroscience")
            result = self.builder.build(cid)
        self.assertIn("needs_disambiguation", result)
        self.assertEqual(result["needs_disambiguation"]["name"], "Nolan Williams")
        self.assertGreaterEqual(len(result["needs_disambiguation"]["candidates"]), 2)

    def test_retrieved_journals_used(self):
        self.builder._retrieve = True
        with mock.patch.object(self.builder, "_retrieve_field_journals", return_value=[
                {"name": "Retrieved Journal", "url": "", "rss": "", "category": "retrieved"}]):
            cid = self.builder.start()["conversation_id"]
            self.builder.message(cid, "领域 神经科学")
            names = [row["name"] for row in self.builder.build(cid)["profile"]["config"]["journals"]]
        self.assertIn("Retrieved Journal", names)

    def test_subfield_journals_added(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 脑机接口")
        names = [row["name"] for row in self.builder.build(cid)["profile"]["config"]["journals"]]
        self.assertIn("Journal of Neural Engineering", names)

    def test_model_failure_does_not_guess(self):
        cid = self.builder.start()["conversation_id"]
        with mock.patch.object(config_builder.ai_summary, "api_key", return_value="k"), \
             mock.patch.object(config_builder.ai_summary, "load_cfg", return_value={}), \
             mock.patch.object(self.builder, "_understand_llm", side_effect=RuntimeError("boom")):
            state = self.builder.message(cid, "我想研究脑机接口")
        self.assertEqual(state["spec"]["fields"], [])
        self.assertIn("没能", state["messages"][-1]["content"])

    def test_parse_spec_rejects_bad_shape(self):
        self.assertIsNone(ConfigBuilder._parse_spec('{"fields": "x"}'))
        self.assertEqual(ConfigBuilder._parse_spec('{"fields": ["a"]}')["fields"], ["a"])

    def test_profile_suggestions_do_not_collapse_non_english_names(self):
        for name in ("肿瘤学", "重症医学", "Клинические исследования"):
            with self.subTest(name=name):
                self.assertEqual(config_builder._slug(name), name.casefold().replace(" ", "-"))

    def test_tool_budget_applies_across_batched_calls_and_requests_a_final_answer(self):
        calls = [{"id": str(i), "function": {"name": "search_works", "arguments": "{}"}}
                 for i in range(5)]
        def completion(message):
            return mock.Mock(status_code=200, json=lambda: {"choices": [{"message": message}]})

        final = {"content": '已记录。\n<<<SPEC>>>\n{"fields":["肿瘤学"]}'}
        with (mock.patch.object(config_builder.ai_summary, "load_cfg",
                                return_value={"model": "example", "base_url": "https://example.org/v1"}),
              mock.patch.object(config_builder.ai_summary, "api_key", return_value="fixture"),
              mock.patch.object(self.builder, "_run_tool", return_value="{}") as run,
              mock.patch.object(config_builder.ai_summary._AI_CLIENT, "post",
                                side_effect=[completion({"tool_calls": calls}), completion(final)]) as post):
            result = self.builder._agent_turn({"messages": [{"role": "user", "content": "肿瘤学"}]})
        self.assertEqual(result[1]["fields"], ["肿瘤学"])
        self.assertEqual(run.call_count, 3)
        self.assertEqual(post.call_args.kwargs["json"]["tool_choice"], "none")

    def test_bare_affiliation_extracted(self):
        cid = self.builder.start()["conversation_id"]
        state = self.builder.message(cid, "学者 Fujiu，Tohoku University，领域 心衰")
        spec = state["spec"]
        self.assertEqual(spec["scholars"], ["Fujiu"])
        self.assertIn("Tohoku University", spec["affiliations"])
        self.assertEqual(spec["fields"], ["心衰"])

    def test_remove_journal_keeps_similar_names(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 神经科学，删掉 Nature")
        names = [row["name"] for row in self.builder.build(cid)["profile"]["config"]["journals"]]
        self.assertNotIn("Nature", names)
        self.assertIn("Nature Neuroscience", names)

    def test_remove_scholar(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "scholars Nolan Williams; fields neuroscience")
        state = self.builder.message(cid, "删掉 Nolan Williams")
        self.assertEqual(state["spec"]["scholars"], [])

    def test_add_journal(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 神经科学，再加上 Journal of Neural Engineering")
        state = self.builder.state(cid)
        self.assertIn("Journal of Neural Engineering", state["spec"]["journals"])
        names = [row["name"] for row in self.builder.build(cid)["profile"]["config"]["journals"]]
        self.assertIn("Journal of Neural Engineering", names)

    def test_journals_expand_for_field(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 神经科学")
        names = [row["name"] for row in self.builder.build(cid)["profile"]["config"]["journals"]]
        self.assertGreaterEqual(len(names), 20)
        self.assertIn("Nature Neuroscience", names)

    def test_conferences_follow_field_domain(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 肿瘤学")
        cfg = self.builder.build(cid)["profile"]["config"]
        self.assertEqual(cfg["sources"]["conferences"]["query"], "oncology")

    def test_policy_feeds_follow_field_domain(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 神经科学")
        feeds = self.builder.build(cid)["profile"]["config"]["policy_feeds"]
        self.assertTrue(any("neuroscience" in url for url in feeds))
        self.assertFalse(any(("psychiatric" in url) or ("/ajp" in url) or ("lanpsy" in url) for url in feeds))

    def test_orcid_and_affiliation_extracted(self):
        cid = self.builder.start()["conversation_id"]
        state = self.builder.message(
            cid, "学者 Jane Doe，ORCID 0000-0003-4368-3203，机构 Stanford University，领域 neuroscience")
        spec = state["spec"]
        self.assertEqual(spec["scholars"], ["Jane Doe"])
        self.assertEqual(spec["orcids"], ["0000-0003-4368-3203"])
        self.assertEqual(spec["affiliations"], ["Stanford University"])
        self.assertEqual(spec["fields"], ["neuroscience"])

    def test_stream_splits_reply_from_spec(self):
        cid = self.builder.start()["conversation_id"]
        combined = ["好的，记下了。\n<<<SPEC>>>\n",
                    '{"scholars": [], "fields": ["脑机接口"], "exclude": [], "journals": []}']
        with mock.patch.object(config_builder.ai_summary, "api_key", return_value="k"), \
             mock.patch.object(config_builder.ai_summary, "load_cfg", return_value={}), \
             mock.patch.object(self.builder, "_stream_reply", return_value=iter(combined)):
            text = "".join(self.builder.stream_message(cid, "脑机接口"))
        self.assertNotIn("SPEC", text)
        self.assertIn("记下了", text)
        self.assertEqual(self.builder.state(cid)["spec"]["fields"], ["脑机接口"])

    def test_stream_marker_may_be_split_across_network_chunks(self):
        cid = self.builder.start()["conversation_id"]
        response = '已记录。\n<<<SPEC>>>\n{"fields":["肿瘤学"]}'
        with (mock.patch.object(config_builder.ai_summary, "api_key", return_value="fixture"),
              mock.patch.object(self.builder, "_agent_turn", return_value=None),
              mock.patch.object(self.builder, "_stream_reply", return_value=iter(response))):
            self.assertEqual("".join(self.builder.stream_message(cid, "肿瘤学")).strip(), "已记录。")
        self.assertEqual(self.builder.state(cid)["spec"]["fields"], ["肿瘤学"])

    def test_builder_blocks_overlapping_edits_only_in_the_same_conversation(self):
        first = self.builder.start()["conversation_id"]
        second = self.builder.start()["conversation_id"]
        response = self.builder.stream_message(first, "领域 神经科学")
        next(response)
        try:
            with self.assertRaisesRegex(ValueError, "上一项"):
                self.builder.message(first, "加上 抑郁症")
            self.assertTrue(self.builder.message(second, "领域 肿瘤学")["ready"])
        finally:
            response.close()
        self.assertTrue(self.builder.message(first, "领域 神经科学")["ready"])

    def test_no_external_topic_skill_does_not_mix_neuroscience_into_oncology(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 肿瘤学")
        with mock.patch.dict("os.environ", {"NEURODAILY_TOPIC_SKILL": str(self.root / "absent")}):
            cfg = self.builder.build(cid)["profile"]["config"]
        self.assertTrue(any("oncology" in url for url in cfg["policy_feeds"]))
        self.assertNotIn("Nature Neuroscience", {row["name"] for row in cfg["journals"]})
        self.assertIn("肿瘤学", cfg["sources"]["google_news_zh"]["query"])

    def test_critical_care_has_news_without_a_local_skill(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 重症医学")
        with mock.patch.dict("os.environ", {"NEURODAILY_TOPIC_SKILL": str(self.root / "absent")}):
            cfg = self.builder.build(cid)["profile"]["config"]
        self.assertTrue(cfg["policy_feeds"])
        self.assertIn("news", cfg["sources"]["policy"]["feed_kinds"].values())
        self.assertEqual(cfg["sources"]["conferences"]["query"], "critical-care")
        self.assertFalse(cfg["sources"]["nih_brain"]["enabled"])

    def test_tool_and_stream_do_not_echo_internal_exception_text(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from neurodaily.config_builder_api import router

        app = FastAPI()
        app.include_router(router(self.builder))
        problem = RuntimeError("private-fixture-value")
        with mock.patch.object(self.builder, "_tool_search_works", side_effect=problem):
            tool = self.builder._run_tool("search_works", {"query": "oncology"})
        self.assertIn("error", json.loads(tool))
        self.assertNotIn("private-fixture-value", tool)
        with TestClient(app) as client:
            for error in (problem, ValueError("private-fixture-value"), config_builder.BuilderNotice("请稍后重试")):
                with mock.patch.object(self.builder, "stream_message", side_effect=error):
                    response = client.post("/api/optimization/builder/messages/stream",
                                           json={"conversation_id": "test", "text": "oncology"})
                self.assertIn("event: error", response.text)
                self.assertNotIn("private-fixture-value", response.text)
                if isinstance(error, config_builder.BuilderNotice):
                    self.assertIn(str(error), response.text)

    def test_scholar_venues_are_merged(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "scholars Real Scholar; fields neuroscience")
        config = self.builder.build(cid)["profile"]["config"]
        names = [row["name"] for row in config["journals"]]
        self.assertIn("Scholar Venue", names)
        self.assertEqual(config["search"]["authors"], ["Real Scholar"])

    def test_save_writes_new_profile(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "scholars A; fields D")
        self.builder.build(cid)
        target = self.root / "profiles" / "my-new.json"
        target.parent.mkdir(parents=True)
        with mock.patch.object(config_builder, "profile_path", return_value=str(target)):
            result = self.builder.save(cid, "My New", activate=False)
        self.assertTrue(target.exists())
        self.assertFalse(result["activated"])
        self.assertEqual(result["profile"], "my-new")

    def test_new_profile_must_not_overwrite_existing_name(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 神经科学")
        self.builder.build(cid)
        target = self.root / "existing.json"
        target.write_text("existing content", encoding="utf-8")
        with mock.patch.object(config_builder, "profile_path", return_value=str(target)):
            with self.assertRaisesRegex(ValueError, "已存在"):
                self.builder.save(cid, "Existing")
        self.assertEqual(target.read_text(), "existing content")

    def test_activation_keeps_operational_settings_and_creates_a_revision(self):
        original = DEFAULT_CONFIG()
        original.scheduled.update(enabled=False, hour=21, minute=45)
        original.output.update(report_language="ru", topic_map=False)
        original.save(self.builder.config_path)
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 肿瘤学")
        self.builder.build(cid)
        target = self.root / "oncology.json"
        with mock.patch.object(config_builder, "profile_path", return_value=str(target)):
            self.builder.save(cid, "oncology", activate=True)
        active = Config.load(self.builder.config_path)
        self.assertEqual(active.profile, "oncology")
        self.assertEqual(active.scheduled, original.scheduled)
        self.assertEqual(active.output, original.output)
        self.assertEqual(list_revisions(self.builder.config_path)[1][0]["origin"], "builder")

    def test_builder_does_not_save_after_a_conversation_or_config_change(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "领域 肿瘤学")
        self.builder.build(cid)
        target = self.root / "another.json"
        with mock.patch.object(config_builder, "profile_path", return_value=str(target)):
            self.assertIsNone(self.builder.message(cid, "加上 神经调控")["draft"])
            with self.assertRaises(ValueError):
                self.builder.save(cid, "another")
            self.builder.build(cid)
            updated = DEFAULT_CONFIG()
            updated.search["query"] = "TS=memory"
            updated.save(self.builder.config_path)
            with self.assertRaises(ValueError):
                self.builder.save(cid, "another", activate=True)
            self.assertFalse(target.exists())
            self.assertEqual(Config.load(self.builder.config_path).search["query"], "TS=memory")
            list(self.builder.stream_message(cid, "加上 细胞治疗"))
            self.assertIsNone(self.builder.state(cid)["draft"])

    def test_skill_output_is_portable_and_scratch_files_are_removed(self):
        cid = self.builder.start()["conversation_id"]
        self.builder.message(cid, "scholars Example Name; fields neuroscience")
        with mock.patch.object(tempfile, "tempdir", str(self.root)):
            document = self.builder.build(cid)["profile"]
        self.assertFalse(list(self.root.glob("builder-*")))
        import_profile(document, DEFAULT_CONFIG())
        with mock.patch.dict("os.environ", {"NEURODAILY_TOPIC_SKILL": str(self.root / "absent")}):
            fallback = self.builder.build(cid)["profile"]
        self.assertNotIn("output", fallback["config"])
        self.assertNotIn("scheduled", fallback["config"])
        self.assertNotIn(str(self.root), json.dumps(fallback))

    def test_missing_conversation(self):
        with self.assertRaises(LookupError):
            self.builder.message("nope", "hello")


if __name__ == "__main__":
    unittest.main()
