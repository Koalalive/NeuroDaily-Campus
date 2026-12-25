import asyncio
from contextlib import closing
from datetime import datetime, timedelta
import os
from pathlib import Path
import re
import sqlite3
import tempfile
from threading import Event
import unittest
from unittest.mock import patch

import httpx

from neurodaily.campus import SESSION_COOKIE, TUNNEL_SESSION_COOKIE, create_campus_app
from neurodaily.campus_queue import SearchQueue
from neurodaily.campus_run_view import recover_archive_evidence, save_evidence
from neurodaily.report_security import prepare_report
from neurodaily.campus_sandbox import publish_report
from neurodaily.campus_schedule import CAMPUS_TZ, DailyRun, DailySettings, next_run, next_slot
from neurodaily.config import Config
from neurodaily.history import get_run, import_campus_report
from neurodaily.optimization import Optimizer, _candidate_config
from neurodaily.optimization_evidence import CAPTURE_VERSION
from neurodaily.optimization_store import Store
from neurodaily.report_feedback import record_key
from neurodaily.workspace_state import account_output


ORIGIN = "http://127.0.0.1:18041"
PASSWORD = "sample test password 402"


@unittest.skipUnless(hasattr(os, "O_NOFOLLOW") and hasattr(os, "O_DIRECTORY"), "needs POSIX file flags")
class SandboxReportTests(unittest.TestCase):
    def test_archive_recovery_preserves_saved_vote_keys_and_marks_reconstructed_evidence(self):
        from neurodaily.demo import build_result
        from neurodaily.render import render_html

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = build_result()
            result.config_profile = "neuro"
            result.history_id = 99
            report = root / "neurodaily_campus_20261206T010000Z-1111111111111111.html"
            report.write_text(render_html(result))
            with account_output(root):
                self.assertTrue(recover_archive_evidence(report, datetime.now(CAMPUS_TZ)))
                indexed = get_run(1)["snapshot"]
            self.assertTrue(indexed["reconstructed"])
            self.assertEqual(indexed["mode"], "archive")
            self.assertEqual(len(indexed["records"]), len(result.items))
            self.assertTrue(all(len(row["archive_feedback_key"]) == 64 for row in indexed["records"]))

    def test_publish_report_accepts_revisions_and_ignores_worker_links(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "worker" / "output"
            output.mkdir(parents=True)
            target = root / "published.html"
            source = output / target.name
            secret = root / "private.txt"
            secret.write_text("private", encoding="utf-8")
            source.symlink_to(secret)
            self.assertIsNone(publish_report(source, target, None))
            self.assertFalse(target.exists())
            source.unlink()
            source.write_text("early report", encoding="utf-8")
            revision = publish_report(source, target, None)
            self.assertIsNotNone(revision)
            self.assertEqual(target.read_text(encoding="utf-8"), "early report")
            moved = output.rename(root / "worker" / "old-output")
            output.symlink_to(moved, target_is_directory=True)
            (moved / target.name).write_text("final report with summary", encoding="utf-8")
            self.assertEqual(publish_report(source, target, revision), revision)
            self.assertEqual(target.read_text(encoding="utf-8"), "early report")
            output.unlink()
            moved.rename(output)
            self.assertNotEqual(publish_report(source, target, revision), revision)
            self.assertEqual(target.read_text(encoding="utf-8"), "final report with summary")


class LocalCampusAccountsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.app = create_campus_app(self.root, ORIGIN, local_auth=True)

    def client(self, origin=ORIGIN, app=None):
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app or self.app), base_url=origin,
                                   headers={"Origin": origin})
        self.addAsyncCleanup(client.aclose)
        return client

    async def sign_in(self, client, username, path="/auth/register", password=PASSWORD):
        return await client.post(path, data={"username": username, "password": password})

    async def wait_for_run(self, client, status):
        async def poll():
            while True:
                result = (await client.get("/api/reports")).json()
                if result["status"] == status:
                    return result
                await asyncio.sleep(.02)
        return await asyncio.wait_for(poll(), timeout=5)

    async def test_workbench_applies_and_rolls_back_an_unnormalized_campus_preset(self):
        async def wait_for_status(target):
            async def poll():
                while (await client.get("/api/optimization/status")).json()["run"]["status"] != target:
                    await asyncio.sleep(.02)
            await asyncio.wait_for(poll(), timeout=5)

        async with self.app.router.lifespan_context(self.app):
            client = self.client()
            await self.sign_in(client, "alice")
            await client.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": False}})
            workspace, = self.root.glob("local-*")
            baseline = (await client.get("/api/config")).json()
            base = Config.from_dict(baseline)
            store = Store(workspace / "output" / "search_optimization.db")
            scope = Optimizer(str(workspace / "settings.json"), store).scope_for(base.profile)
            conversation = store.conversation(scope, base.profile, new=True)
            patch_data = {"global_keywords": [*base.global_keywords, "fixture keyword"]}
            row = store.launch(scope, conversation, {
                "base": base.to_dict(), "base_version": base.version(), "stage": "review", "labels": [],
            }, "Review a keyword")
            store.update(scope, row["id"], {
                "status": "review", "snapshot": {"version": CAPTURE_VERSION},
                "choices": [{"id": "candidate", "patch": patch_data}],
            })
            run = "/api/optimization/runs/" + row["id"]
            self.assertEqual((await client.post(run + "/accept", json={"candidate_id": "candidate"})).status_code, 200)
            await wait_for_status("applied")
            actual = Config.from_dict((await client.get("/api/config")).json())
            self.assertEqual(store.get(scope, row["id"])["applied_version"], actual.version())
            # Simulate an already applied record persisted by the previous release.
            raw = _candidate_config(base, patch_data).version()
            self.assertNotEqual(raw, actual.version())
            store.update(scope, row["id"], {"applied_version": raw})
            self.assertEqual((await client.post(run + "/rollback")).status_code, 200)
            await wait_for_status("rolled_back")
            self.assertEqual((await client.get("/api/config")).json(), baseline)

    async def test_workbench_can_start_another_account_while_a_worker_waits(self):
        entered, release, second_started = Event(), Event(), Event()
        workspaces = []

        def tick(engine, _stop):
            if engine.workspace.name == workspaces[0]:
                entered.set()
                release.wait(6)
            else:
                second_started.set()

        with (patch("neurodaily.campus_optimization.configured", return_value=True),
              patch("neurodaily.campus_optimization.CampusOptimizer.tick", new=tick)):
            async with self.app.router.lifespan_context(self.app):
                first, second = self.client(), self.client()
                await self.sign_in(first, "alice")
                workspaces.extend(path.name for path in self.root.glob("local-*") if path.is_dir())
                try:
                    one = await first.post("/api/optimization/messages", json={"text": "First fixture"})
                    self.assertEqual(one.status_code, 200)
                    self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                    await self.sign_in(second, "bobby")
                    two = await second.post("/api/optimization/messages", json={"text": "Second fixture"})
                    self.assertEqual(two.status_code, 200)
                    self.assertTrue(await asyncio.to_thread(second_started.wait, 1.5))
                finally:
                    release.set()

    async def test_workbench_redispatches_a_queued_task_when_its_preset_is_selected_again(self):
        first_tick, release, other_preset, resumed = Event(), Event(), Event(), Event()
        original_profile = None

        def tick(engine, _stop):
            scope, config = engine.current()
            if config.profile != original_profile:
                other_preset.set()
                return None
            run = engine.store.pending(scope)
            if run is None:
                return None
            if not first_tick.is_set():
                first_tick.set()
                release.wait(5)
                return 0
            engine.store.update(scope, run["id"], {"status": "completed", "stage": "done"})
            resumed.set()
            return None

        with (patch("neurodaily.campus_optimization.configured", return_value=True),
              patch("neurodaily.campus_optimization.CampusOptimizer.tick", new=tick)):
            async with self.app.router.lifespan_context(self.app):
                account = self.client()
                await self.sign_in(account, "alice")
                await account.put("/api/settings", json={"preset": "neuroscience", "scheduled": {"enabled": False}})
                original_profile = (await account.get("/api/config")).json()["profile"]
                run = (await account.post("/api/optimization/messages", json={"text": "Review memory research"})).json()["run"]
                self.assertTrue(await asyncio.to_thread(first_tick.wait, 2))
                try:
                    changed = await account.put("/api/settings", json={"preset": "oncology"})
                    self.assertEqual(changed.status_code, 200)
                finally:
                    release.set()
                self.assertTrue(await asyncio.to_thread(other_preset.wait, 2))
                restored = await account.put("/api/settings", json={"preset": "neuroscience"})
                self.assertEqual(restored.status_code, 200)
                self.assertTrue(await asyncio.to_thread(resumed.wait, 2))
                status = (await account.get("/api/optimization/status")).json()["run"]
                self.assertEqual((status["id"], status["status"]), (run["id"], "completed"))

    async def test_workbench_applies_unverified_draft_and_preserves_rollback_history(self):
        async with self.app.router.lifespan_context(self.app):
            owner = self.client()
            await self.sign_in(owner, "alice")
            workspace, = self.root.glob("local-*")
            base = Config.from_dict((await owner.get("/api/config")).json())
            store = Store(workspace / "output" / "search_optimization.db")
            scope = Optimizer(str(workspace / "settings.json"), store).scope_for(base.profile)
            conversation = store.conversation(scope, base.profile, new=True)
            row = store.launch(scope, conversation, {"base": base.to_dict(), "base_version": base.version(), "stage": "done"},
                               "Follow a new topic")
            patch_data = {"global_keywords": [*base.global_keywords, "fixture topic"]}
            store.update(scope, row["id"], {"status": "completed", "drafts": [{
                "id": "draft", "patch": patch_data, "title": "New topic", "round": 1,
            }]})
            revisions = "/api/config/revisions"
            original = (await owner.get(revisions)).json()["revisions"][0]
            path = "/api/optimization/runs/" + row["id"]
            decision = {"candidate_id": "draft"}
            download = await owner.get(path + "/candidates/draft/export")
            self.assertEqual(download.status_code, 200)
            imported = await owner.post("/api/config/import", json=download.json())
            self.assertEqual(imported.status_code, 200)
            self.assertFalse(imported.json()["applied"])
            self.assertEqual((await owner.post(path + "/accept", json=decision)).status_code, 409)
            self.assertEqual((await owner.post(path + "/apply-draft", json=decision)).status_code, 200)

            async def wait_for(expected):
                while (await owner.get("/api/optimization/status")).json()["run"]["status"] != expected:
                    await asyncio.sleep(.02)

            await asyncio.wait_for(wait_for("applied"), timeout=5)
            current = (await owner.get("/api/config")).json()
            self.assertIn("fixture topic", current["global_keywords"])
            applied = (await owner.get(revisions)).json()["revisions"][0]
            self.assertEqual(applied["origin"], "optimization_draft")
            self.assertEqual(applied["provenance"]["candidate_id"], "draft")
            self.assertEqual((await owner.post(path + "/rollback")).status_code, 200)
            await asyncio.wait_for(wait_for("rolled_back"), timeout=5)
            self.assertEqual((await owner.get("/api/config")).json()["global_keywords"], base.global_keywords)
            preview = await owner.get(f'{revisions}/{applied["id"]}')
            self.assertIn("fixture topic", preview.json()["diff"])
            restored = await owner.post(f'{revisions}/{applied["id"]}/restore',
                                        headers={"If-Match": preview.headers["etag"]})
            self.assertEqual(restored.status_code, 200)
            ledger = (await owner.get(revisions)).json()
            self.assertEqual(ledger["current_revision"], applied["revision"])
            self.assertEqual(ledger["revisions"][0]["provenance"]["restored_revision"], applied["id"])
            self.assertIn(original["id"], [revision["id"] for revision in ledger["revisions"]])
            stale = await owner.post(f'{revisions}/{original["id"]}/restore',
                                     headers={"If-Match": preview.headers["etag"]})
            self.assertEqual(stale.status_code, 409)

    async def test_login_opens_settings_and_manual_search_requires_saved_settings(self):
        client = self.client()
        self.assertEqual((await client.get("/runs")).status_code, 303)
        self.assertEqual((await self.sign_in(client, "alice")).headers["location"], "/")
        page = await client.get("/")
        self.assertIn("openTab('/settings')", page.text)
        settings = await client.get("/settings?ui=1")
        self.assertIn('id="research_presets"', settings.text)
        self.assertIn('id="sch_enabled"', settings.text)
        self.assertEqual(settings.headers["X-Frame-Options"], "SAMEORIGIN")
        self.assertEqual((await client.get("/api/config")).json()["scheduled"]["enabled"], True)
        self.assertEqual((await client.get("/api/launchd/status")).json()["state"], "unsaved")
        self.assertEqual((await client.post("/api/run", json={})).status_code, 409)
        self.assertEqual((await client.put("/api/settings", json={"scheduled": {"hour": 24}})).status_code, 422)
        saved = await client.put("/api/settings", json={"preset": "oncology"})
        self.assertEqual(saved.status_code, 200)
        self.assertTrue((await client.get("/api/reports")).json()["configured"])
        self.assertEqual((await client.get("/runs")).headers["location"], "/history")
        self.assertIn("Search History", (await client.get("/history")).text)

    async def test_desktop_config_adapter_keeps_research_and_schedule_per_account(self):
        alice, bob = self.client(), self.client()
        self.assertEqual((await alice.get("/api/config")).status_code, 401)
        await self.sign_in(alice, "alice")
        await self.sign_in(bob, "bob")
        original = await alice.get("/api/config")
        draft = original.json()
        draft["profile"] = "test-profile"
        draft["scheduled"].update(enabled=True, hour=15)
        draft["search"]["query"] = "TS=tumor"
        draft["output"].update(dir="/irrelevant", report_language="en")
        draft["sources"]["pubmed"]["url"] = "https://example.test/not-a-campus-endpoint"
        accepted = await alice.post("/api/config", json=draft, headers={"If-Match": original.headers["ETag"]})
        self.assertEqual(accepted.status_code, 200)
        alice_config = (await alice.get("/api/config")).json()
        self.assertEqual(alice_config["profile"], "test-profile")
        self.assertEqual(alice_config["search"]["query"], "TS=tumor")
        self.assertEqual(alice_config["output"]["dir"], "")
        self.assertNotIn("url", alice_config["sources"]["pubmed"])
        bob_config = (await bob.get("/api/config")).json()
        self.assertNotEqual(bob_config["profile"], "test-profile")
        self.assertTrue(bob_config["scheduled"]["enabled"])
        self.assertFalse((await bob.get("/api/reports")).json()["schedule"]["enabled"])
        self.assertEqual((await alice.get("/api/launchd/status")).json()["schedule"], "15:00")
        stale = await alice.post("/api/config", json=draft, headers={"If-Match": original.headers["ETag"]})
        self.assertEqual(stale.status_code, 409)

    async def test_default_schedule_starts_on_first_save_and_preserves_opt_out(self):
        current = datetime(2026, 12, 6, 7, 55, tzinfo=CAMPUS_TZ)
        client = self.client()
        await self.sign_in(client, "alice")
        restarted = create_campus_app(self.root, ORIGIN, local_auth=True)
        with patch("neurodaily.campus_schedule.campus_now", return_value=current):
            async with restarted.router.lifespan_context(restarted):
                client = self.client(app=restarted)
                await self.sign_in(client, "alice", "/auth/login")
                before = (await client.get("/api/reports")).json()
                self.assertFalse(before["schedule"]["enabled"])
                draft = await client.get("/api/config")
                self.assertEqual(draft.json()["scheduled"]["hour"], 8)
                self.assertEqual((await client.post("/api/config", json=draft.json())).status_code, 200)
                saved = (await client.get("/api/reports")).json()
                self.assertEqual(saved["schedule"]["next_run"], "2026-12-06T08:00:00+08:00")
                await client.put("/api/settings", json={"scheduled": {"enabled": False}})
                await client.put("/api/settings", json={"scheduled": {"hour": 7}})
                self.assertFalse((await client.get("/api/settings")).json()["scheduled"]["enabled"])

    async def test_report_invitation_is_read_only_and_revocation_cuts_off_viewers(self):
        alice, bob, guest = self.client(), self.client(), self.client()
        self.assertEqual((await guest.post("/api/report-sharing")).status_code, 401)
        await self.sign_in(alice, "alice")
        await alice.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": False}})
        alice_path, = self.root.glob("local-*/settings.json")
        await self.sign_in(bob, "bob")
        await bob.put("/api/settings", json={"preset": "critical-care", "scheduled": {"enabled": False}})
        bob_path, = (path for path in self.root.glob("local-*/settings.json") if path != alice_path)
        alice_name = "neurodaily_campus_20261206T010000Z-1111111111111111.html"
        bob_name = "neurodaily_campus_20261206T010000Z-2222222222222222.html"
        (alice_path.parent / "output" / alice_name).write_text(
            '<html><meta name="nd-report-profile" content="oncology">Alice\'s report</html>')
        (bob_path.parent / "output" / bob_name).write_text("<html>Bob's report</html>")
        (alice_path.parent / "output" / alice_name.replace(".html", "-demo.html")).write_text("demo")

        generated = await alice.post("/api/report-sharing")
        self.assertEqual(generated.status_code, 201)
        code = generated.json()["code"]
        self.assertEqual((await alice.get("/api/report-sharing")).json(), generated.json())
        self.assertEqual(generated.json()["url"], ORIGIN + "/share#invite=" + code)
        self.assertIn("「肿瘤学」科研日报", generated.json()["message"])
        self.assertIn("https://github.com/Koalalive/NeuroDaily-Campus", generated.json()["message"])
        self.assertNotIn(code, (self.root / "report-invites.sqlite3").read_bytes().decode("latin1"))
        self.assertEqual((await guest.get("/share/reports")).status_code, 303)
        self.assertEqual((await guest.post("/share/open", data={"code": code})).status_code, 303)
        reports = (await guest.get("/share/reports")).text
        self.assertIn(alice_name, reports)
        self.assertNotIn(bob_name, reports)
        self.assertNotIn("-demo.html", reports)
        report = await guest.get("/share/reports/" + alice_name)
        self.assertIn("Alice's report", report.text)
        self.assertIn("sandbox", report.headers["content-security-policy"])
        opened = await guest.post("/share/open", data={"code": code, "latest": "1"})
        self.assertEqual(opened.headers["location"], "/share/reports/" + alice_name)
        self.assertEqual((await guest.get("/share/reports/" + bob_name)).status_code, 404)
        await alice.put("/api/settings", json={"preset": "critical-care", "scheduled": {"enabled": False}})
        self.assertIn("「肿瘤学」", (await alice.get("/api/report-sharing")).json()["message"])
        self.assertEqual((await guest.get("/api/config")).status_code, 401)
        self.assertEqual((await guest.get("/api/optimization")).status_code, 401)
        self.assertEqual((await guest.post("/api/run")).status_code, 401)
        self.assertEqual((await guest.post("/api/config", json={})).status_code, 401)
        self.assertEqual((await guest.delete("/api/report-sharing")).status_code, 401)
        self.assertEqual((await alice.delete("/api/report-sharing")).status_code, 200)
        self.assertEqual((await guest.get("/share/reports/" + alice_name)).status_code, 404)
        self.assertEqual((await guest.post("/share/open", data={"code": code})).status_code, 403)

    async def test_invitation_is_bound_to_saved_profile_even_before_its_first_report(self):
        owner, guest = self.client(), self.client()
        await self.sign_in(owner, "alice")
        await owner.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": False}})
        output, = self.root.glob("local-*/output")
        older = "neurodaily_campus_20261206T010000Z-1111111111111111.html"
        other = older.replace("1206", "1207")
        unmarked = older.replace("1206", "1208")
        (output / other).write_text('<html><meta name="nd-report-profile" content="neuro">Private</html>')
        generated = await owner.post("/api/report-sharing")
        self.assertIn("「肿瘤学」", generated.json()["message"])
        opened = await guest.post("/share/open", data={"code": generated.json()["code"], "latest": "1"})
        self.assertEqual(opened.headers["location"], "/share/reports")
        (output / older).write_text('<html><meta name="nd-report-profile" content="oncology">Public</html>')
        (output / unmarked).write_text("<html>Unknown subject</html>")
        index = (await guest.get("/share/reports")).text
        self.assertIn(older, index)
        for name in (other, unmarked):
            self.assertNotIn(name, index)
            self.assertEqual((await guest.get("/share/reports/" + name)).status_code, 404)
            self.assertEqual((await owner.get("/reports/" + name)).status_code, 200)
        self.assertEqual((await guest.get("/share/reports/" + older)).status_code, 200)

    async def test_stale_share_form_cannot_rotate_an_active_invitation(self):
        owner = self.client()
        await self.sign_in(owner, "alice")
        current = await owner.get("/api/config")
        code = (await owner.post("/api/report-sharing")).json()["code"]
        await owner.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": False}})
        stale = await owner.post("/api/report-sharing", headers={"If-Match": current.headers["etag"]})
        self.assertEqual(stale.status_code, 409)
        self.assertEqual((await owner.get("/api/report-sharing")).json()["code"], code)

    async def test_invitation_without_profile_requires_owner_to_renew_it(self):
        owner, guest = self.client(), self.client()
        await self.sign_in(owner, "alice")
        code = (await owner.post("/api/report-sharing")).json()["code"]
        with closing(sqlite3.connect(self.root / "report-invites.sqlite3")) as db, db:
            db.execute("DELETE FROM report_invite_details")
        self.assertTrue((await owner.get("/api/report-sharing")).json()["legacy"])
        self.assertEqual((await guest.post("/share/open", data={"code": code})).status_code, 403)
        renewed = (await owner.post("/api/report-sharing")).json()["code"]
        self.assertEqual((await guest.post("/share/open", data={"code": renewed})).status_code, 303)

    async def test_public_help_and_example_use_the_read_only_invitation_history(self):
        from urllib.parse import parse_qs, urlsplit

        owner = self.client()
        await self.sign_in(owner, "sampleowner")
        await owner.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": False}})
        output, = self.root.glob("local-*/output")
        names = [f"neurodaily_campus_2026120{day}T010000Z-1111111111111111.html" for day in (5, 6)]
        for name in names:
            (output / name).write_text('<html><meta name="nd-report-profile" content="oncology">Example</html>')
        code = (await owner.post("/api/report-sharing")).json()["code"]
        app = create_campus_app(self.root, ORIGIN, local_auth=True, example_invite=code)
        guest = self.client(app=app)
        login, help_page = await guest.get("/"), await guest.get("/help")
        for page in (login, help_page):
            self.assertEqual(page.status_code, 200)
            self.assertIn('/share/example', page.text)
            self.assertNotIn(code, page.text)
        sample = await guest.get("/share/example")
        self.assertEqual(sample.status_code, 303)
        self.assertEqual(sample.headers["cache-control"], "no-store")
        share = urlsplit(sample.headers["location"])
        self.assertEqual((share.path, share.query), ("/share", "view=history"))
        opened = await guest.post("/share/open", data={"code": parse_qs(share.fragment)["invite"][0]})
        self.assertEqual(opened.headers["location"], "/share/reports")
        history = await guest.get("/share/reports")
        for name in names:
            self.assertIn(name, history.text)
        self.assertEqual((await guest.post("/api/config", json={})).status_code, 401)
        self.assertEqual((await guest.post("/api/config/revisions/1/restore")).status_code, 401)
        await owner.delete("/api/report-sharing")
        self.assertEqual((await guest.get("/share/example")).status_code, 404)

    async def test_owner_feedback_uses_account_report_id_and_works_through_https_proxy(self):
        origin = "https://campus.example.test"
        live = create_campus_app(self.root, origin, local_auth=True)

        async def front_proxy(scope, receive, send):
            await live({**scope, "scheme": "http"}, receive, send)

        owner = self.client(origin=origin, app=front_proxy)
        await self.sign_in(owner, "alice")
        workspace, = self.root.glob("local-*")
        output = workspace / "output"
        output.mkdir(exist_ok=True)
        name = "neurodaily_campus_20261206T010000Z-1111111111111111.html"
        (output / name).write_text('<html lang="zh"><head><meta name="nd-report-run-id" content="99"></head>'
                                   '<body><script>window.untrusted=true</script></body></html>')
        record = {"kind": "paper", "ids": ["fixture:one"], "title": "Evidence", "source": "pubmed"}
        profile = (await owner.get("/api/config")).json()["profile"]
        with account_output(output):
            import_campus_report(name, {"fingerprint": "fixture", "profile": profile,
                "started_at": "2026-12-06T09:00:00", "finished_at": "2026-12-06T09:00:01",
                "item_count": 1, "source_counts": {"pubmed": 1},
                "snapshot": {"mode": "manual", "records": [record], "sources": []}})
        with patch("neurodaily.campus.prepare_report", wraps=prepare_report) as sanitize:
            response = await owner.get("/reports/" + name)
            repeated = await owner.get("/reports/" + name)
            self.assertEqual(sanitize.call_count, 1)
            first_nonce = re.search(r"script-src 'nonce-([^']+)'", response.headers["content-security-policy"])[1]
            next_nonce = re.search(r"script-src 'nonce-([^']+)'", repeated.headers["content-security-policy"])[1]
            self.assertNotEqual(first_nonce, next_nonce)
            self.assertIn(f'<script nonce="{next_nonce}"', repeated.text)
            self.assertNotIn(first_nonce, repeated.text)
            (output / name).write_text(f'<html><head><meta name="nd-report-profile" content="{profile}"></head>'
                                       '<body>Updated report</body></html>')
            refreshed = await owner.get("/reports/" + name)
            self.assertIn("Updated report", refreshed.text)
            self.assertEqual(sanitize.call_count, 2)
        self.assertIn('id="nd-report-feedback" data-run-id="1"', response.text)
        self.assertNotIn("window.untrusted", response.text)
        self.assertIn("nonce-", response.headers["content-security-policy"])
        key = record_key(record)
        vote = {"record_key": key, "relevant": True}
        self.assertEqual((await owner.post("/api/history/1/feedback", json=vote)).status_code, 200)
        self.assertTrue((await owner.get("/api/history/1/feedback")).json()["feedback"][key])
        anon = self.client(origin=origin, app=front_proxy)
        self.assertEqual((await anon.post("/api/history/1/feedback", json=vote)).status_code, 401)
        code = (await owner.post("/api/report-sharing")).json()["code"]
        await anon.post("/share/open", data={"code": code})
        shared = await anon.get("/share/reports/" + name)
        self.assertEqual(shared.status_code, 200)
        self.assertNotIn('id="nd-report-feedback"', shared.text)

    async def test_crossref_alone_is_rejected_as_not_a_discovery_source(self):
        client = self.client()
        await self.sign_in(client, "alice")
        config = (await client.get("/api/config")).json()
        for name, source in config["sources"].items():
            source["enabled"] = name == "crossref"
        for route in ("/api/config", "/api/search/preview"):
            response = await client.post(route, json=config)
            self.assertEqual(response.status_code, 400)
            self.assertIn("Crossref", response.json()["error"])

    async def test_importing_only_one_source_never_enables_unlisted_adapters(self):
        from neurodaily.sources import registry_for

        owner = self.client()
        await self.sign_in(owner, "alice")
        cfg = (await owner.get("/api/config/export")).json()
        cfg["config"]["sources"] = {"pubmed": {"enabled": True}}
        response = await owner.post("/api/config/import?apply=true", json=cfg)
        self.assertEqual(response.status_code, 200)
        settings = Config.from_dict((await owner.get("/api/config")).json())
        actual = {name for name in registry_for(settings) if settings.source_opts(name).get("enabled", True)}
        self.assertEqual(actual, {"pubmed"})
        cfg["config"]["sources"]["pubmed"]["enabled"] = False
        for path in ("/api/config/import", "/api/config/import?apply=true"):
            rejected = await owner.post(path, json=cfg)
            self.assertEqual(rejected.status_code, 400)
        self.assertEqual(Config.from_dict((await owner.get("/api/config")).json()).version(), settings.version())

    async def test_invalid_research_values_do_not_change_the_saved_config(self):
        owner = self.client()
        await self.sign_in(owner, "alice")
        original = await owner.get("/api/config")
        for field, invalid in (
            ("sources", {"pubmed": {"enabled": "false"}}),
            ("sources", {"pubmed": {"filter_keywords": "stroke"}}),
            ("sources", {"pubmed": {"max_results": "0"}}),
            ("disciplines", [{"name": "Example", "keywords": ["example"], "enabled": "false"}]),
            ("windows", {"daily_trials_hours": -1}),
            ("windows", {"manual_paper_hours": "one week"}),
            ("windows", {"news_hours": True}),
            ("windows", {"news_hours": 10 ** 50}),
            ("output", {"topic_map": "false"}),
            ("output", {"topic_concurrency": 5}),
            ("output", {"ai_summary": "false"}),
            ("profile", "  "),
        ):
            with self.subTest(field=field, invalid=invalid):
                response = await owner.post("/api/config", json={**original.json(), field: invalid})
                self.assertEqual(response.status_code, 400)
                self.assertEqual((await owner.get("/api/config")).headers["etag"], original.headers["etag"])

    async def test_rss_only_without_subscriptions_is_rejected_on_save_and_preview(self):
        client = self.client()
        await self.sign_in(client, "alice")
        config = (await client.get("/api/config")).json()
        config.update(policy_feeds=[], journals=[])
        for selected in ("policy", "journal"):
            for name, source in config["sources"].items():
                source["enabled"] = name == selected
            for route in ("/api/config", "/api/search/preview"):
                response = await client.post(route, json=config)
                self.assertEqual(response.status_code, 400)
                self.assertIn("RSS 订阅", response.json()["error"])

    async def test_archived_other_profile_is_readable_in_workbench_without_switching_settings(self):
        client, other = self.client(), self.client()
        await self.sign_in(client, "alice")
        await client.put("/api/settings", json={"preset": "critical-care", "scheduled": {"enabled": False}})
        workspace, = self.root.glob("local-*")
        output = workspace / "output"
        filename = "neurodaily_campus_20261206T010000Z-1111111111111111.html"
        (output / filename).write_text('<html lang="zh"><body><table><tr data-agent-source="pubmed">'
                                       '<td>PubMed timeout</td></tr></table></body></html>')
        record = {"kind": "paper", "ids": ["fixture:one"], "title": "Archived oncology article", "source": "pubmed"}
        with account_output(output):
            import_campus_report(filename, {"fingerprint": "fixture", "profile": "oncology",
                "started_at": "2026-12-06T09:00:00", "finished_at": "2026-12-06T09:00:01",
                "item_count": 1, "source_counts": {"pubmed": 1},
                "snapshot": {"mode": "archive", "reconstructed": True, "records": [record], "sources": []}})
        key = record_key(record)
        handoff = (await client.get("/api/history/1/agent-context", params={"record": key})).json()
        self.assertEqual(handoff["report_profile"], "oncology")
        self.assertEqual(handoff["entry"]["title"], record["title"])
        self.assertEqual((await client.get("/api/optimization?history_run_id=1")).status_code, 200)
        plan = await client.post("/api/optimization/plan", json={
            "text": "Read saved record", "history_run_id": 1, "record": key,
        })
        self.assertEqual(plan.status_code, 200)
        self.assertEqual(plan.json()["profile"], "critical-care")
        self.assertEqual(plan.json()["handoff"]["report_profile"], "oncology")
        self.assertEqual((await client.get("/api/config")).json()["profile"], "critical-care")
        report = await client.get("/reports/" + filename)
        self.assertIn('data-diagnostic-sources="[]"', report.text)
        self.assertEqual((await client.get("/api/history/1/agent-context", params={"source": "pubmed"})).status_code, 404)
        await self.sign_in(other, "bob")
        self.assertEqual((await other.get("/api/optimization?history_run_id=1")).status_code, 404)

    async def test_campus_geolocation_is_default_on_and_billing_settings_are_absent(self):
        client = self.client()
        await self.sign_in(client, "alice")
        config = (await client.get("/api/config")).json()
        self.assertTrue(config["output"]["geo_enabled"])
        self.assertEqual((await client.get("/billing")).status_code, 404)
        self.assertEqual((await client.get("/api/billing/settings")).status_code, 404)
        config["output"]["geo_enabled"] = False
        self.assertEqual((await client.post("/api/config", json=config)).status_code, 200)
        self.assertFalse((await client.get("/api/config")).json()["output"]["geo_enabled"])

    async def test_workbench_and_config_revisions_are_account_local(self):
        alice, bob = self.client(), self.client()
        self.assertEqual((await alice.get("/api/optimization")).status_code, 401)
        await self.sign_in(alice, "alice")
        await self.sign_in(bob, "bob")
        for row in ("0", str(2**63)):
            self.assertEqual((await alice.get(f"/api/config/revisions/{row}")).status_code, 422)
            self.assertEqual((await alice.post(f"/api/config/revisions/{row}/restore")).status_code, 422)
        self.assertIn("optimization-workbench", (await alice.get("/agent")).text)
        session = (await alice.post("/api/optimization/conversations")).json()
        key = session["conversation_id"]
        self.assertEqual((await bob.get("/api/optimization", params={"conversation_id": key})).status_code, 404)
        plan = await alice.post("/api/optimization/plan", json={"text": "Check PubMed", "conversation_id": key})
        self.assertEqual(plan.status_code, 200)
        self.assertTrue(plan.json()["plan_fingerprint"])
        self.assertEqual((await alice.put("/api/settings", json={"query": "TS=memory"})).status_code, 200)
        saved = (await alice.get("/api/config/revisions")).json()["revisions"]
        self.assertGreaterEqual(len(saved), 2)
        restored = await alice.get(f"/api/config/revisions/{saved[-1]['id']}")
        self.assertEqual((await bob.get(f"/api/config/revisions/{saved[0]['id']}")).status_code, 404)
        request = await alice.post(f"/api/config/revisions/{saved[-1]['id']}/restore",
                                   headers={"If-Match": restored.headers["ETag"]})
        self.assertEqual(request.status_code, 200)
        self.assertEqual((await alice.get("/api/config")).json()["search"].get("query", ""), "")

    async def test_saved_schedule_runs_at_its_time_and_does_not_repeat_after_restart(self):
        current = datetime(2026, 12, 6, 7, 59, tzinfo=CAMPUS_TZ)
        ran = asyncio.Event()

        async def generate(workspace, settings, preset, filename, *, demo, mode):
            self.assertFalse(demo)
            self.assertEqual(mode, "daily")
            self.assertEqual(settings.preset, "oncology")
            output = workspace / "output"
            output.mkdir(exist_ok=True)
            (output / filename).write_text("<html>定时日报</html>", encoding="utf-8")
            ran.set()

        with (patch("neurodaily.campus_schedule.campus_now", side_effect=lambda: current),
              patch("neurodaily.campus_schedule.POLL_SECONDS", 0.01),
              patch("neurodaily.campus._generate_report", side_effect=generate) as generator):
            async with self.app.router.lifespan_context(self.app):
                alice, bob = self.client(), self.client()
                await self.sign_in(alice, "alice")
                await self.sign_in(bob, "bob")
                saved = await alice.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": True}})
                self.assertEqual(saved.status_code, 200)
                self.assertEqual((await alice.get("/api/reports")).json()["schedule"]["next_run"],
                                 "2026-12-06T08:00:00+08:00")
                generator.assert_not_awaited()
                current += timedelta(minutes=1)
                await asyncio.wait_for(ran.wait(), timeout=4)
                result = await self.wait_for_run(alice, "completed")
                self.assertEqual(result["status"], "completed")
                self.assertTrue(result["search"]["automatic"])
                self.assertEqual(result["schedule"]["last_run"]["status"], "completed")
                self.assertEqual(len(result["reports"]), 1)
                self.assertEqual((await bob.get("/api/reports")).json()["reports"], [])
                self.assertEqual((await bob.get("/reports/" + result["reports"][0])).status_code, 404)

            self.app = create_campus_app(self.root, ORIGIN, local_auth=True)
            async with self.app.router.lifespan_context(self.app):
                returning = self.client()
                await self.sign_in(returning, "alice", "/auth/login")
                after_restart = (await returning.get("/api/reports")).json()
                self.assertEqual(after_restart["schedule"]["next_run"], "2026-12-07T08:00:00+08:00")
                self.assertEqual(after_restart["reports"], result["reports"])
                generator.assert_awaited_once()

    def test_daily_schedule_retries_once_within_the_same_day(self):
        current = datetime(2026, 12, 6, 23, 50, tzinfo=CAMPUS_TZ)
        settings = DailySettings(enabled=True)
        failed = DailyRun(day=current.date(), filename="report.html", state="failed", attempts=1,
                          finished_at=current)
        self.assertEqual(next_run(settings, failed, current), current + timedelta(minutes=5))
        exhausted = failed.model_copy(update={"attempts": 2})
        tomorrow = datetime(2026, 12, 7, 8, 0, tzinfo=CAMPUS_TZ)
        self.assertEqual(next_run(settings, exhausted, current), tomorrow)
        near_midnight = failed.model_copy(update={"finished_at": current + timedelta(minutes=7)})
        self.assertEqual(next_run(settings, near_midnight, current), tomorrow)

    async def test_daily_scheduler_survives_a_transient_read_failure_for_one_account(self):
        accounts = [self.client(), self.client()]
        for client, name in zip(accounts, ("alice", "bob")):
            await self.sign_in(client, name)
            await client.put("/api/settings", json={"scheduled": {"enabled": True}})
        now = datetime(2026, 12, 7, 8, 1, tzinfo=CAMPUS_TZ)
        finished = asyncio.Event()
        executed = []

        async def worker(workspace, _settings, _preset, filename, **_options):
            executed.append(workspace)
            (workspace / "output" / filename).write_text("<html>Daily</html>")
            if len(executed) == 2:
                finished.set()

        with (patch("neurodaily.campus_schedule.campus_now", return_value=now),
              patch("neurodaily.campus_schedule.POLL_SECONDS", 0.01),
              patch.object(SearchQueue, "daily", side_effect=[sqlite3.OperationalError("busy"), None, None]),
              patch("neurodaily.campus._generate_report", side_effect=worker)):
            async with self.app.router.lifespan_context(self.app):
                await asyncio.wait_for(finished.wait(), timeout=2)
                for client in accounts:
                    result = await self.wait_for_run(client, "completed")
                    self.assertEqual(result["schedule"]["last_run"]["attempts"], 1)
        self.assertCountEqual(executed, list(self.root.resolve().glob("local-*")))

    async def test_paused_schedule_can_be_disabled_and_explicitly_reenabled(self):
        client = self.client()
        await self.sign_in(client, "alice")
        await client.put("/api/settings", json={"scheduled": {"enabled": True}})
        self.assertEqual((await client.post("/api/service/pause")).status_code, 200)
        config = (await client.get("/api/config")).json()
        config["search"]["query"] = "TI=attention"
        self.assertEqual((await client.post("/api/config", json=config)).status_code, 200)
        self.assertTrue((await client.get("/api/launchd/status")).json()["paused"])
        for path in ("/api/config", "/api/settings"):
            for enabled in (False, True):
                if path == "/api/config":
                    config["scheduled"]["enabled"] = enabled
                    result = await client.post(path, json=config)
                else:
                    result = await client.put(path, json={"scheduled": {"enabled": enabled}})
                self.assertEqual(result.status_code, 200)
                status = (await client.get("/api/launchd/status")).json()
                self.assertEqual(status["enabled"], enabled)
            await client.post("/api/service/pause")

    def test_daily_schedule_catches_up_previous_pending_slot_until_six(self):
        now = datetime(2026, 12, 7, 2, 0, tzinfo=CAMPUS_TZ)
        yesterday = (now - timedelta(days=1)).date()
        previous = DailyRun(day=yesterday, filename="report.html")
        due, day = next_slot(DailySettings(), previous, now)
        self.assertEqual(day, yesterday)
        self.assertLess(due, now)
        self.assertEqual(next_slot(DailySettings(), previous, now.replace(hour=6)),
                         (now.replace(hour=8), now.date()))

    async def test_yesterdays_queued_catchup_expires_before_worker_start(self):
        current = datetime(2026, 12, 7, 5, 59, tzinfo=CAMPUS_TZ)
        manual = asyncio.Event()
        started = asyncio.Event()

        async def worker(*_args, mode, **_options):
            self.assertEqual(mode, "manual")
            started.set()
            await manual.wait()

        with (patch("neurodaily.campus_schedule.campus_now", side_effect=lambda: current),
              patch("neurodaily.campus_schedule.POLL_SECONDS", 0.01),
              patch("neurodaily.campus.SEARCH_WORKERS", 1),
              patch("neurodaily.campus._generate_report", side_effect=worker) as generate):
            async with self.app.router.lifespan_context(self.app):
                first, second = self.client(), self.client()
                await self.sign_in(first, "alice")
                await first.put("/api/settings", json={"scheduled": {"enabled": False}})
                await first.post("/api/run")
                await asyncio.wait_for(started.wait(), timeout=2)
                first_scope, = self.root.glob("local-*")
                await self.sign_in(second, "bob")
                second_scope, = (path for path in self.root.glob("local-*") if path != first_scope)
                last = DailyRun(day=(current - timedelta(days=1)).date(),
                                filename="neurodaily_campus_20261206T010000Z-1111111111111111.html")
                (second_scope / "scheduled-run.json").write_text(last.model_dump_json())
                await second.put("/api/settings", json={"scheduled": {"enabled": True}})
                for _ in range(60):
                    if (await second.get("/api/reports")).json()["queued"]:
                        break
                    await asyncio.sleep(0.01)
                else:
                    self.fail("Yesterday's search was not queued")
                current = current.replace(hour=6, minute=1)
                manual.set()
                for _ in range(60):
                    state = (await second.get("/api/reports")).json()
                    if state["status"] == "failed":
                        break
                    await asyncio.sleep(0.01)
                generate.assert_awaited_once()
                self.assertEqual(state["search"]["reason"], "expired")
                self.assertIn("超出补跑时限", (await second.get("/history")).text)

    async def test_daily_retry_keeps_both_attempts_under_the_same_report(self):
        current = datetime(2026, 12, 7, 8, 1, tzinfo=CAMPUS_TZ)
        failed = asyncio.Event()
        succeeded = asyncio.Event()
        filenames = []

        async def worker(workspace, _settings, _preset, filename, **_options):
            filenames.append(filename)
            if len(filenames) == 1:
                failed.set()
                raise TimeoutError
            (workspace / "output" / filename).write_text("<html>Daily retry</html>")
            succeeded.set()

        with (patch("neurodaily.campus_schedule.campus_now", side_effect=lambda: current),
              patch("neurodaily.campus_schedule.POLL_SECONDS", 0.01),
              patch("neurodaily.campus._generate_report", side_effect=worker)):
            async with self.app.router.lifespan_context(self.app):
                owner = self.client()
                await self.sign_in(owner, "alice")
                await owner.put("/api/settings", json={"scheduled": {"enabled": True}})
                await asyncio.wait_for(failed.wait(), timeout=2)
                current += timedelta(minutes=6)
                await asyncio.wait_for(succeeded.wait(), timeout=2)
                self.assertEqual(filenames, [filenames[0]] * 2)
                await self.wait_for_run(owner, "completed")
                table = (await owner.get("/history")).text
                self.assertIn("第 1 次", table)
                self.assertIn("超过运行时限", table)
                self.assertIn("第 2 次", table)

    async def test_manual_admission_survives_restart_with_same_task_and_window(self):
        started = asyncio.Event()
        rerun = asyncio.Event()
        received = []

        async def generate(workspace, _settings, _preset, filename, **kwargs):
            received.append((filename, kwargs["hours"]))
            if len(received) == 1:
                started.set()
                await asyncio.Future()
            output = workspace / "output"
            (output / filename).write_text('<html data-campus-state="final"></html>')
            save_evidence(output / filename, {"fingerprint": "fixture", "profile": "neuro",
                "started_at": "2026-12-06T09:00:00", "finished_at": "2026-12-06T09:00:01",
                "item_count": 0, "source_counts": {}, "snapshot": {"mode": "manual", "records": [], "sources": []}})
            rerun.set()

        with patch("neurodaily.campus._generate_report", side_effect=generate):
            async with self.app.router.lifespan_context(self.app):
                client = self.client()
                await self.sign_in(client, "alice")
                await client.put("/api/settings", json={"scheduled": {"enabled": False}})
                admitted = await client.post("/api/run?hours=42")
                self.assertEqual(admitted.status_code, 202)
                await asyncio.wait_for(started.wait(), timeout=3)
            restarted = create_campus_app(self.root, ORIGIN, local_auth=True)
            async with restarted.router.lifespan_context(restarted):
                await asyncio.wait_for(rerun.wait(), timeout=3)
                client = self.client(app=restarted)
                await self.sign_in(client, "alice", "/auth/login")
                status = await self.wait_for_run(client, "completed")
                self.assertEqual(status["status"], "completed")
                self.assertEqual(status["schedule"]["state"], "disabled")
        self.assertEqual(received, [(admitted.json()["task_id"], 42)] * 2)

    async def test_completion_retries_after_sqlite_write_lock(self):
        started, release = asyncio.Event(), asyncio.Event()
        failed = Event()
        record_completion = SearchQueue.finish

        def finish(queue, *args, **kwargs):
            try:
                return record_completion(queue, *args, **kwargs)
            except sqlite3.OperationalError:
                failed.set()
                raise

        async def generate(workspace, _settings, _preset, filename, **_options):
            started.set()
            await release.wait()
            output = workspace / "output"
            output.mkdir(exist_ok=True)
            (output / filename).write_text('<html data-campus-state="final"></html>')

        with (patch.object(SearchQueue, "finish", finish),
              patch("neurodaily.campus._generate_report", side_effect=generate)):
            async with self.app.router.lifespan_context(self.app):
                client = self.client()
                await self.sign_in(client, "alice")
                first = await client.post("/api/run", json={"demo": True})
                await asyncio.wait_for(started.wait(), timeout=3)
                with closing(sqlite3.connect(self.root / "campus-search.sqlite3")) as writer:
                    writer.execute("BEGIN IMMEDIATE")
                    release.set()
                    self.assertTrue(await asyncio.to_thread(failed.wait, 5))
                    writer.rollback()
                for _ in range(150):
                    status = (await client.get("/api/reports")).json()["status"]
                    if status != "running":
                        break
                    await asyncio.sleep(.02)
                self.assertEqual(status, "completed")
                self.assertEqual((await client.get("/reports/" + first.json()["task_id"])).status_code, 200)
                self.assertEqual((await client.post("/api/run", json={"demo": True})).status_code, 202)

    async def test_timeout_ends_interim_report_and_share_keeps_completed_report(self):
        async def generate(workspace, _settings, _preset, filename, **_options):
            path = workspace / "output" / filename
            path.write_text('<html data-campus-state="base"><p>Base records</p></html>')
            raise TimeoutError

        client = self.client()
        await self.sign_in(client, "alice")
        await client.put("/api/settings", json={"scheduled": {"enabled": False}})
        workspace, = self.root.glob("local-*")
        complete = "neurodaily_campus_20260101T010000Z-0123456789abcdef.html"
        (workspace / "output" / complete).write_text(
            '<html data-campus-state="final"><meta name="nd-report-profile" content="neuro"></html>')
        with patch("neurodaily.campus._generate_report", side_effect=generate):
            admitted = await client.post("/api/run")
            for _ in range(40):
                result = (await client.get("/api/reports")).json()
                if result["status"] == "partial":
                    break
                await asyncio.sleep(0.01)
        self.assertEqual(result["search"]["reason"], "timeout")
        self.assertTrue(result["search"]["report_ready"])
        history = (await client.get("/history")).text
        self.assertIn("超过运行时限", history)
        content = (await client.get("/reports/" + admitted.json()["task_id"])).text
        self.assertIn('data-campus-state="ended"', content)
        self.assertIn("Base records", content)
        code = (await client.post("/api/report-sharing")).json()["code"]
        guest = self.client()
        opened = await guest.post("/share/open", data={"code": code, "latest": "1"})
        self.assertEqual(opened.headers["location"], "/share/reports/" + complete)
        self.assertEqual((await guest.get("/share/reports/" + admitted.json()["task_id"])).status_code, 404)

    async def test_manual_run_can_be_polled_after_the_daily_run_starts(self):
        current = datetime(2026, 12, 14, 7, 59, tzinfo=CAMPUS_TZ)
        manual_started = asyncio.Event()
        finish_manual = asyncio.Event()
        daily_started = asyncio.Event()

        async def worker(workspace, _settings, _preset, filename, *, mode, **_options):
            if mode == "daily":
                daily_started.set()
                await asyncio.Future()
            manual_started.set()
            await finish_manual.wait()
            (workspace / "output" / filename).write_text('<html data-campus-state="final"></html>')

        with (patch("neurodaily.campus_schedule.campus_now", side_effect=lambda: current),
              patch("neurodaily.campus_schedule.POLL_SECONDS", 0.02),
              patch("neurodaily.campus._generate_report", side_effect=worker),
              patch("neurodaily.campus.ingest_evidence", return_value=True)):
            async with self.app.router.lifespan_context(self.app):
                owner = self.client()
                await self.sign_in(owner, "alice")
                await owner.put("/api/settings", json={"scheduled": {"enabled": True}})
                admitted = await owner.post("/api/run")
                self.assertEqual(admitted.status_code, 202)
                filename = admitted.json()["task_id"]
                await asyncio.wait_for(manual_started.wait(), 2)

                task_url = "/api/run/" + filename
                active = await owner.get(task_url)
                self.assertEqual(active.status_code, 200)
                self.assertEqual(active.json()["status"], "running")
                current += timedelta(minutes=2)
                finish_manual.set()
                await asyncio.wait_for(daily_started.wait(), 2)
                now_running = (await owner.get("/api/reports")).json()["search"]
                self.assertNotEqual(now_running["id"], filename)
                self.assertTrue(now_running["automatic"])

                finished = (await owner.get(task_url)).json()
                self.assertEqual((finished["id"], finished["status"]), (filename, "completed"))
                self.assertFalse(finished["automatic"])
                self.assertTrue(finished["report_ready"])
                self.assertEqual(finished["started_at"], "2026-12-14T07:59:00+08:00")
                second = self.client()
                await self.sign_in(second, "bob")
                self.assertEqual((await second.get(task_url)).status_code, 404)

    async def test_latest_report_prefers_live_reports_even_with_many_newer_demos(self):
        owner = self.client()
        await self.sign_in(owner, "alice")
        workspace, = self.root.glob("local-*")
        output = workspace / "output"
        output.mkdir()
        demo = "neurodaily_campus_20261214T001500Z-0000000000000033-demo.html"
        (output / demo).write_text("<html>Fixture demo report</html>")
        self.assertIn("Fixture demo report", (await owner.get("/report/latest")).text)

        live = "neurodaily_campus_20261213T001500Z-0000000000000000.html"
        (output / live).write_text('<html data-campus-state="final">Fixture live report</html>')
        for sequence in range(51):
            (output / f"neurodaily_campus_20261214T001500Z-{sequence:016x}-demo.html").write_text(
                "<html>Fixture demo report</html>")
        result = (await owner.get("/api/reports")).json()
        self.assertEqual(len(result["reports"]), 50)
        self.assertEqual(result["latest_report"], live)
        self.assertIn("Fixture live report", (await owner.get("/report/latest")).text)
        self.assertIn('/reports/' + demo, (await owner.get("/history", params={"include_demo": "true"})).text)
        self.assertIn("Fixture demo report", (await owner.get("/reports/" + demo)).text)

    async def test_active_invite_and_history_filter_before_pagination(self):
        owner, guest = self.client(), self.client()
        await self.sign_in(owner, "alice")
        await owner.put("/api/settings", json={"preset": "oncology", "scheduled": {"enabled": False}})
        workspace, = self.root.glob("local-*")
        output = workspace / "output"
        output.mkdir(exist_ok=True)
        report = "neurodaily_campus_20261213T000000Z-0123456789abcdef.html"
        (output / report).write_text(
            '<html data-campus-state="final"><meta name="nd-report-profile" content="oncology">Original report</html>')
        for index in range(51):
            newer = f"neurodaily_campus_20261214T000000Z-{index:016x}-demo.html"
            (output / newer).write_text("<html>Sample report</html>")
        invite = (await owner.post("/api/report-sharing")).json()["code"]
        opened = await guest.post("/share/open", data={"code": invite, "latest": "1"})
        self.assertEqual(opened.headers["location"], "/share/reports/" + report)
        self.assertIn(report, (await guest.get("/share/reports")).text)
        self.assertIn(report, (await owner.get("/history")).text)
        all_runs = (await owner.get("/history", params={"include_demo": "true", "page": 2})).text
        self.assertIn(report, all_runs)
        self.assertIn("-demo.html", all_runs)
        for index in range(51):
            newer = f"neurodaily_campus_20261214T010000Z-{index:016x}.html"
            (output / newer).write_text(
                '<html data-campus-state="final"><meta name="nd-report-profile" content="oncology">Newer report</html>')
        self.assertIn('page=2', (await guest.get("/share/reports")).text)
        self.assertIn(report, (await guest.get("/share/reports", params={"page": 2})).text)
        self.assertIn(report, (await owner.get("/history", params={"page": 2})).text)

    async def test_interrupted_scheduled_search_resumes_with_the_same_report_name(self):
        current = datetime(2026, 12, 6, 8, 5, tzinfo=CAMPUS_TZ)
        started = asyncio.Event()
        resumed = asyncio.Event()
        filenames = []

        async def generate(workspace, settings, preset, filename, *, demo, mode):
            filenames.append(filename)
            if len(filenames) == 1:
                started.set()
                await asyncio.Future()
            resumed.set()

        with (patch("neurodaily.campus_schedule.campus_now", return_value=current),
              patch("neurodaily.campus._generate_report", side_effect=generate)):
            async with self.app.router.lifespan_context(self.app):
                client = self.client()
                await self.sign_in(client, "alice")
                await client.put("/api/settings", json={"scheduled": {"enabled": True}})
                await asyncio.wait_for(started.wait(), timeout=4)
                state = (await client.get("/api/reports")).json()
                self.assertTrue(state["running"] and state["automatic"])
                denied = await client.post("/api/run", json={})
                self.assertEqual(denied.status_code, 409)

            self.app = create_campus_app(self.root, ORIGIN, local_auth=True)
            async with self.app.router.lifespan_context(self.app):
                await asyncio.wait_for(resumed.wait(), timeout=4)
                self.assertEqual(filenames, [filenames[0], filenames[0]])
                returning = self.client()
                returning.cookies.update(client.cookies)
                await self.wait_for_run(returning, "completed")

    async def test_accounts_and_reports_are_isolated_across_restart(self):
        alice, bob = self.client(), self.client()
        page = await alice.get("/")
        self.assertIn("创建账户", page.text)
        self.assertEqual((await alice.get("/api/settings")).status_code, 401)
        created = await self.sign_in(alice, "Alice")
        self.assertEqual(created.status_code, 303)
        self.assertIn("HttpOnly", created.headers["set-cookie"])
        self.assertIn("SameSite=lax", created.headers["set-cookie"])
        self.assertIn(TUNNEL_SESSION_COOKIE, alice.cookies)
        self.assertEqual((await self.sign_in(bob, "bob")).status_code, 303)
        self.assertEqual((await alice.put("/api/settings", json={"preset": "oncology"})).status_code, 200)
        self.assertEqual((await bob.get("/api/settings")).json()["preset"], "neuroscience")
        self.assertEqual((await alice.post("/api/run", json={"demo": True})).status_code, 202)
        for _ in range(200):
            await asyncio.sleep(0.05)
            result = (await alice.get("/api/reports")).json()
            if not result["running"]:
                break
        self.assertEqual(result["status"], "completed")
        report = "/reports/" + result["reports"][0]
        self.assertEqual((await alice.get(report)).status_code, 200)
        self.assertEqual((await bob.get("/api/reports")).json()["reports"], [])
        self.assertEqual((await bob.get(report)).status_code, 404)
        with closing(sqlite3.connect(self.root / "accounts.sqlite3")) as db:
            rows = db.execute("SELECT salt, password_hash FROM accounts").fetchall()
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0][0], rows[1][0])
        self.assertNotEqual(rows[0][1], rows[1][1])
        self.assertNotIn(PASSWORD.encode(), (self.root / "accounts.sqlite3").read_bytes())

        self.app = create_campus_app(self.root, ORIGIN, local_auth=True)
        returning = self.client()
        returning.cookies.update(alice.cookies)
        self.assertEqual((await returning.get("/api/settings")).json()["preset"], "oncology")
        self.assertEqual((await returning.get(report)).status_code, 200)

    async def test_password_change_and_admin_reset_revoke_sessions(self):
        owner, other = self.client(), self.client()
        self.assertEqual((await self.sign_in(owner, "alice")).status_code, 303)
        self.assertEqual((await self.sign_in(other, "alice", "/auth/login")).status_code, 303)
        self.assertEqual((await other.get("/auth/password")).status_code, 200)
        replacement = "another strong test password"
        change = await owner.post("/auth/password", data={
            "current_password": PASSWORD, "new_password": replacement,
        })
        self.assertEqual(change.status_code, 200)
        self.assertEqual((await other.get("/api/settings")).status_code, 401)
        self.assertEqual((await self.sign_in(owner, "alice", "/auth/login")).status_code, 401)
        self.assertEqual((await self.sign_in(owner, "alice", "/auth/login", replacement)).status_code, 303)

        from neurodaily.campus_accounts import Accounts

        code = Accounts(self.root).issue_reset_code("alice")
        reset = {"username": "alice", "code": code, "new_password": PASSWORD}
        self.assertEqual((await other.post("/auth/reset", data=reset)).status_code, 200)
        self.assertEqual((await owner.get("/api/settings")).status_code, 401)
        self.assertEqual((await other.post("/auth/reset", data=reset)).status_code, 400)
        self.assertEqual((await self.sign_in(owner, "alice", "/auth/login")).status_code, 303)

    async def test_invalid_login_cross_origin_and_logout(self):
        client = self.client()
        self.assertEqual((await self.sign_in(client, "alice", password="short")).status_code, 400)
        refused = await client.post("/auth/register", headers={"Origin": "https://other.example.test"},
                                    data={"username": "alice", "password": PASSWORD})
        self.assertEqual(refused.status_code, 403)
        self.assertEqual((await self.sign_in(client, "alice")).status_code, 303)
        other = self.client()
        duplicate = await self.sign_in(other, "ALICE", password="a different password")
        self.assertEqual(duplicate.status_code, 409)
        refusal = await self.sign_in(other, "alice", "/auth/login", "a different password")
        self.assertEqual(refusal.status_code, 401)
        self.assertEqual((await other.get("/api/settings")).status_code, 401)
        token = client.cookies.get(TUNNEL_SESSION_COOKIE)
        self.assertEqual((await client.post("/auth/logout")).status_code, 303)
        client.cookies.set(TUNNEL_SESSION_COOKIE, token)
        self.assertEqual((await client.get("/api/settings")).status_code, 401)

    async def test_registration_errors_keep_the_registration_form(self):
        client = self.client()
        login = await client.get("/")
        self.assertIn('href="/auth/register"', login.text)
        self.assertIn('autocomplete="current-password"', login.text)
        form = await client.get("/auth/register")
        self.assertEqual(form.status_code, 200)
        self.assertIn('autocomplete="new-password"', form.text)
        self.assertEqual((await client.get("/campus-assets/campus.css")).status_code, 200)
        failed = await self.sign_in(client, "<bad>", password="short")
        self.assertEqual(failed.status_code, 400)
        self.assertIn('action="/auth/register"', failed.text)
        self.assertIn('value="&lt;bad&gt;"', failed.text)
        self.assertNotIn('value="short"', failed.text)

    async def test_network_http_is_rejected_and_https_cookies_are_secure(self):
        with self.assertRaises(ValueError):
            create_campus_app(self.root, "http://192.0.2.10", local_auth=True)
        wrong_port = await self.client().get("/", headers={"Host": "127.0.0.1:8041"})
        self.assertEqual(wrong_port.status_code, 400)
        origin = "https://neurodaily.example.test"
        app = create_campus_app(self.root, origin, local_auth=True)
        client = self.client(origin, app)
        created = await self.sign_in(client, "alice")
        self.assertEqual(created.status_code, 303)
        self.assertIn("Secure", created.headers["set-cookie"])
        self.assertIn(SESSION_COOKIE, client.cookies)
        self.assertEqual((await client.get("/api/settings")).status_code, 200)

    async def test_one_hundred_concurrent_reads_preserve_account_boundaries(self):
        alice, bob, anonymous = self.client(), self.client(), self.client()
        self.assertEqual((await self.sign_in(alice, "alice")).status_code, 303)
        self.assertEqual((await self.sign_in(bob, "bob")).status_code, 303)
        self.assertEqual((await alice.put("/api/settings", json={"preset": "oncology"})).status_code, 200)
        owner, = self.root.glob("local-*/settings.json")
        report_dir = owner.parent / "output"
        report_dir.mkdir(exist_ok=True)
        filename = "neurodaily_campus_20261206T010000Z-0123456789abcdef.html"
        (report_dir / filename).write_text("<html>Alice's report</html>", encoding="utf-8")
        path = f"/reports/{filename}"
        calls = []
        expected = []
        for client, route, count, code, text in (
            (alice, "/api/settings", 25, 200, "oncology"),
            (bob, "/api/settings", 25, 200, "neuroscience"),
            (alice, path, 20, 200, "Alice's report"),
            (bob, path, 20, 404, ""),
            (anonymous, path, 10, 401, ""),
        ):
            calls.extend(client.get(route) for _ in range(count))
            expected.extend([(code, text)] * count)
        for response, (code, text) in zip(await asyncio.gather(*calls), expected):
            self.assertEqual(response.status_code, code)
            self.assertIn(text, response.text)
            self.assertEqual(response.headers["cache-control"], "no-store")

    async def test_duplicate_registration_is_atomic_and_authentication_burst_is_bounded(self):
        first, second = self.client(), self.client()
        registrations = await asyncio.gather(self.sign_in(first, "alice"), self.sign_in(second, "ALICE"))
        self.assertEqual(sorted(response.status_code for response in registrations), [303, 409])
        client = self.client()
        safe = self.client()
        self.assertEqual((await self.sign_in(safe, "bob")).status_code, 303)
        await safe.post("/auth/logout")
        burst = await asyncio.gather(*(self.sign_in(client, "alice", "/auth/login", "invalid password")
                                       for _ in range(100)))
        accepted = sum(response.status_code == 401 for response in burst)
        limited = sum(response.status_code == 429 for response in burst)
        self.assertGreaterEqual(accepted, 1)
        self.assertLessEqual(accepted, 6)
        self.assertEqual(accepted + limited, 100)
        self.assertEqual((await self.sign_in(safe, "bob", "/auth/login")).status_code, 303)
        self.assertEqual((await client.get("/api/settings")).status_code, 401)

    async def test_parallel_reports_use_distinct_subprocesses_and_workspaces(self):
        first, second, third = self.client(), self.client(), self.client()
        for client, username in ((first, "alice"), (second, "bob"), (third, "charlie")):
            self.assertEqual((await self.sign_in(client, username)).status_code, 303)
        spawn = asyncio.create_subprocess_exec
        children = []
        both_started = asyncio.Event()
        release_children = asyncio.Event()

        async def observe_child(*args, **kwargs):
            child = await spawn(*args, **kwargs)
            children.append((child.pid, kwargs["env"], args))
            if len(children) == 2:
                both_started.set()
            await release_children.wait()
            return child

        with (patch.dict(os.environ, {"NEURODAILY_TEST_PARENT_SECRET": "test-only"}),
              patch("neurodaily.campus.asyncio.create_subprocess_exec", side_effect=observe_child)):
            try:
                started = await asyncio.gather(*(client.post("/api/run", json={"demo": True})
                                                 for client in (first, second)))
                self.assertEqual([response.status_code for response in started], [202, 202])
                await asyncio.wait_for(both_started.wait(), timeout=5)
                duplicate = await first.post("/api/run", json={"demo": True})
                queued = await third.post("/api/run", json={"demo": True})
                state = (await third.get("/api/reports")).json()
                simultaneous = children[:]
            finally:
                release_children.set()
                for _ in range(200):
                    reports = [(await client.get("/api/reports")).json() for client in (first, second, third)]
                    if all(not (report["running"] or report["queued"]) for report in reports):
                        break
                    await asyncio.sleep(0.05)
            self.assertEqual(duplicate.status_code, 409)
            self.assertEqual((queued.status_code, queued.json()["status"]), (202, "queued"))
            self.assertEqual((state["queued"], state["queue_position"]), (True, 1))
            self.assertEqual(state["search"]["status"], "queued")
            self.assertEqual(len({pid for pid, _, _ in simultaneous}), 2)
            self.assertEqual(len({env["NEURODAILY_HOME"] for _, env, _ in simultaneous}), 2)
            for _, env, args in simultaneous:
                self.assertEqual(env["TZ"], "Asia/Shanghai")
                workspace = Path(env["NEURODAILY_HOME"])
                self.assertEqual(workspace.parent, self.root.resolve())
                self.assertEqual(env["HOME"], str(workspace))
                self.assertIn(str(workspace / "config" / "config.json"), args)
                self.assertNotIn("NEURODAILY_TEST_PARENT_SECRET", env)
            self.assertTrue(all(report["status"] == "completed" for report in reports))
            first_report = "/reports/" + reports[0]["reports"][0]
            second_report = "/reports/" + reports[1]["reports"][0]
            self.assertEqual((await first.get(second_report)).status_code, 404)
            self.assertEqual((await second.get(first_report)).status_code, 404)
