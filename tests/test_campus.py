import asyncio
from contextlib import closing
from datetime import datetime
import sqlite3
import tempfile
from threading import Event
from time import perf_counter
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import httpx

from neurodaily.campus import SESSION_COOKIE, STATE_COOKIE, create_campus_app
from neurodaily import campus_schedule
from neurodaily.campus_queue import SearchQueue
from neurodaily.sources.google_news import _query


ORIGIN = "https://demo.example.test"


class CampusTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.app = create_campus_app(self.root, ORIGIN, "test-client", "unused-test-secret")

    async def client(self):
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url=ORIGIN,
                                   headers={"Origin": ORIGIN})
        self.addAsyncCleanup(client.aclose)
        return client

    async def login(self, client, account):
        start = await client.get("/auth/login")
        self.assertEqual(start.status_code, 303)
        params = parse_qs(urlsplit(start.headers["location"]).query)
        self.assertEqual(params["scope"], ["basic"])
        self.assertEqual(params["redirect_uri"], [ORIGIN + "/auth/callback"])
        with patch("neurodaily.campus._exchange_code", new_callable=AsyncMock) as provider:
            provider.return_value = {"id": f"test-{account}", "account": account, "kind": "canvas.profile"}
            response = await client.get("/auth/callback", params={"state": params["state"][0], "code": "test-code"})
            provider.assert_awaited_once_with("test-code", ORIGIN + "/auth/callback", "test-client",
                                              "unused-test-secret")
        self.assertEqual(response.status_code, 303)
        self.assertIn("HttpOnly", response.headers["set-cookie"])
        self.assertIn("Secure", response.headers["set-cookie"])
        return params["state"][0]

    async def test_settings_and_offline_report_are_private_and_persist(self):
        first, second = await self.client(), await self.client()
        self.assertEqual((await first.get("/api/settings")).status_code, 401)
        self.assertIn("使用 jAccount 登录", (await first.get("/")).text)
        await self.login(first, "alice")
        await self.login(second, "bob")
        options = {"preset": "oncology", "keywords": ["tumor"], "query": "TS=tumor", "language": "en",
                   "scheduled": {"enabled": False, "hour": 8, "minute": 0}}
        self.assertEqual((await first.put("/api/settings", json=options)).json(), options)
        self.assertEqual((await second.get("/api/settings")).json()["preset"], "neuroscience")
        self.assertIn("openTab('/settings')", (await first.get("/")).text)
        self.assertIn("NeuroDaily Settings", (await first.get("/settings")).text)
        self.assertIn("尚无已保存的日报", (await first.get("/report/latest")).text)
        self.assertEqual((await first.post("/api/run", json={"demo": True})).status_code, 202)
        for _ in range(200):
            await asyncio.sleep(0.05)
            report_list = (await first.get("/api/reports")).json()
            if not report_list["running"]:
                break
        self.assertEqual(report_list["status"], "completed")
        self.assertEqual(len(report_list["reports"]), 1)
        self.assertTrue(report_list["search"]["report_ready"])
        self.assertGreater(report_list["search"]["item_count"], 0)
        self.assertTrue(report_list["search"]["started_at"].endswith("+08:00"))
        path = "/reports/" + report_list["reports"][0]
        history = await first.get("/history")
        self.assertIn("NeuroDaily History", history.text)
        self.assertIn(path, history.text)
        report = await first.get(path)
        self.assertEqual(report.status_code, 200)
        self.assertIn("sandbox", report.headers["content-security-policy"])
        self.assertIn("Personal dashboard", report.text)
        self.assertIn("Sample report", report.text)
        self.assertNotIn('id="runNow"', report.text)
        self.assertEqual((await second.get("/api/reports")).json()["reports"], [])
        self.assertEqual((await second.get(path)).status_code, 404)

        self.app = create_campus_app(self.root, ORIGIN, "test-client", "unused-test-secret")
        returning = await self.client()
        await self.login(returning, "alice")
        self.assertEqual((await returning.get("/api/settings")).json(), options)
        self.assertEqual((await returning.get(path)).status_code, 200)

    async def test_callback_state_is_bound_to_browser_and_used_once(self):
        first, second = await self.client(), await self.client()
        state = await self.login(first, "alice")
        with patch("neurodaily.campus._exchange_code", new_callable=AsyncMock) as provider:
            params = {"state": state, "code": "test-code"}
            self.assertEqual((await second.get("/auth/callback", params=params)).status_code, 400)
            first.cookies.set(STATE_COOKIE, state, domain="demo.example.test", path="/")
            self.assertEqual((await first.get("/auth/callback", params=params)).status_code, 400)
            provider.assert_not_called()

    async def test_write_locked_admission_leaves_other_accounts_responsive(self):
        first, second = await self.client(), await self.client()
        await self.login(first, "alice")
        await self.login(second, "bob")
        entered = Event()
        enqueue = SearchQueue.enqueue

        def submit(queue, *args):
            entered.set()
            enqueue(queue, *args)

        async def read_and_resubmit():
            self.assertTrue(await asyncio.to_thread(entered.wait, 3))
            self.assertEqual((await second.get("/api/settings")).status_code, 200)
            self.assertEqual((await first.post("/api/run", json={"demo": True})).status_code, 409)
            return perf_counter() - start

        with (closing(sqlite3.connect(self.root / "campus-search.sqlite3")) as writer,
              patch.object(SearchQueue, "enqueue", submit)):
            writer.execute("BEGIN IMMEDIATE")
            start = perf_counter()
            result, other_account_time = await asyncio.gather(
                first.post("/api/run", json={"demo": True}), read_and_resubmit()
            )
        self.assertEqual(result.status_code, 503)
        self.assertLess(other_account_time, 1.5)
        with patch("neurodaily.campus.SEARCH_WORKERS", 0):
            self.assertEqual((await first.post("/api/run", json={"demo": True})).status_code, 202)

    async def test_disable_schedule_disarms_queued_job_during_write_lock(self):
        first, second = await self.client(), await self.client()
        await self.login(first, "alice")
        await self.login(second, "bob")
        now = datetime(2026, 12, 12, 8, 2, tzinfo=campus_schedule.CAMPUS_TZ)
        dispatched = []

        async def generate(*args, mode, **kwargs):
            dispatched.append(mode)

        with (patch("neurodaily.campus_schedule.campus_now", return_value=now),
              patch("neurodaily.campus_schedule.POLL_SECONDS", .02),
              patch("neurodaily.campus.SEARCH_WORKERS", 0),
              patch("neurodaily.campus._generate_report", side_effect=generate)):
            async with self.app.router.lifespan_context(self.app):
                await first.put("/api/settings", json={"scheduled": {"enabled": True}})
                for _ in range(100):
                    if (await first.get("/api/reports")).json()["queued"]:
                        break
                    await asyncio.sleep(.02)
                else:
                    self.fail("Scheduled test job never queued")
                with closing(sqlite3.connect(self.root / "campus-search.sqlite3")) as writer:
                    writer.execute("BEGIN IMMEDIATE")
                    saved = await first.put("/api/settings", json={"scheduled": {"enabled": False}})
                    self.assertEqual(saved.status_code, 200)
                    status = (await first.get("/api/reports")).json()
                    self.assertEqual(status["status"], "interrupted")
                    self.assertFalse(status["queued"])
                    self.assertFalse(status["schedule"]["enabled"])
                with patch("neurodaily.campus.SEARCH_WORKERS", 1):
                    self.assertEqual((await second.post("/api/run", json={"demo": True})).status_code, 202)
                    for _ in range(100):
                        if dispatched and not (await second.get("/api/reports")).json()["running"]:
                            break
                        await asyncio.sleep(.02)
                self.assertEqual(dispatched, ["manual"])

    async def test_schedule_changed_while_admitting_never_starts_old_job(self):
        client = await self.client()
        await self.login(client, "alice")
        now = datetime(2026, 12, 12, 8, 2, tzinfo=campus_schedule.CAMPUS_TZ)
        entered, release = Event(), Event()
        enqueue = SearchQueue.enqueue

        def submit(queue, owner, filename, payload, daily):
            if daily:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("Test did not release scheduled admission")
            enqueue(queue, owner, filename, payload, daily)

        with (patch("neurodaily.campus_schedule.campus_now", return_value=now),
              patch("neurodaily.campus._generate_report", new_callable=AsyncMock) as generate,
              patch.object(SearchQueue, "enqueue", submit)):
            async with self.app.router.lifespan_context(self.app):
                try:
                    await client.put("/api/settings", json={"scheduled": {"enabled": True}})
                    self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                    self.assertEqual((await client.put("/api/settings", json={
                        "scheduled": {"enabled": False},
                    })).status_code, 200)
                finally:
                    release.set()
                for _ in range(100):
                    status = (await client.get("/api/reports")).json()
                    if status["status"] == "interrupted":
                        break
                    await asyncio.sleep(.02)
                else:
                    self.fail("Obsolete admission was not invalidated")
                self.assertFalse(status["schedule"]["enabled"])
                generate.assert_not_awaited()

    async def test_explicit_google_news_query_overrides_profile_defaults(self):
        client = await self.client()
        await self.login(client, "alice")
        config = (await client.get("/api/config")).json()
        custom = "重症医学通气检索样例"
        config["sources"]["google_news_zh"].update({"enabled": True, "query": custom})
        self.assertEqual((await client.post("/api/config", json=config)).status_code, 200)
        options = (await client.get("/api/config")).json()["sources"]["google_news_zh"]
        self.assertTrue(options["queries"])
        self.assertEqual(_query(options), f"({custom})")
        self.assertEqual(_query({"query": " ", "queries": ["重症医学"]}), "(重症医学)")

    async def test_settings_require_same_origin_and_logout_revokes_session(self):
        client = await self.client()
        await self.login(client, "alice")
        refused = await client.put("/api/settings", json={"language": "en"},
                                   headers={"Origin": "https://other.example.test"})
        self.assertEqual(refused.status_code, 403)
        invalid = await client.put("/api/settings", json={"query": "TS=("})
        self.assertEqual(invalid.status_code, 422)
        unknown = await client.put("/api/settings", json={"output": {"dir": "/tmp"}})
        self.assertEqual(unknown.status_code, 422)
        self.assertEqual((await client.get("/api/settings")).json()["language"], "zh")
        token = client.cookies.get(SESSION_COOKIE)
        self.assertEqual((await client.post("/auth/logout")).status_code, 303)
        client.cookies.set(SESSION_COOKIE, token, domain="demo.example.test", path="/")
        self.assertEqual((await client.get("/api/settings")).status_code, 401)
