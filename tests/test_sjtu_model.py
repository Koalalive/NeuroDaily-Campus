import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import httpx

from neurodaily import ai_summary, campus_sandbox, sjtu_model


class SjtuQueueTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

    def test_request_budget_persists_between_processes(self):
        path = self.directory / "quota.sqlite3"
        child = """
import sys
import httpx
from pathlib import Path
from neurodaily import sjtu_model
sjtu_model.time.time = lambda: float(sys.argv[2])
sjtu_model.MAX_WAIT_SECONDS = 0.08
sjtu_model.POLL_SECONDS = 0.01
queue = sjtu_model.RequestQueue(Path(sys.argv[1]))
admitted = 0
for _ in range(int(sys.argv[3])):
    try:
        with queue.turn(5):
            admitted += 1
    except httpx.PoolTimeout:
        break
print(admitted)
"""
        def send(at, count):
            result = subprocess.run([sys.executable, "-c", child, str(path), str(at), str(count)],
                                    capture_output=True, text=True, check=True, timeout=10)
            return int(result.stdout)

        self.assertEqual(send(100, 20), 20)
        self.assertEqual(send(150, 1), 0)
        self.assertEqual(send(161, 1), 1)

    def test_pending_requests_resume_in_arrival_order(self):
        queue = sjtu_model.RequestQueue(self.directory / "quota.sqlite3")
        completed = []

        def send(number):
            with queue.turn(5):
                completed.append(number)

        with (patch.object(sjtu_model, "REQUEST_LIMIT", 1), patch.object(sjtu_model, "WINDOW_SECONDS", 0.4),
              patch.object(sjtu_model, "POLL_SECONDS", 0.01), ThreadPoolExecutor(max_workers=2) as pool):
            send(0)
            first = pool.submit(send, 1)
            end = time.monotonic() + 2
            while queue.status()["waiting"] != 1 and not first.done() and time.monotonic() < end:
                time.sleep(0.005)
            second = pool.submit(send, 2)
            first.result(timeout=3)
            second.result(timeout=3)
            self.assertEqual(completed, [0, 1, 2])
            self.assertEqual(queue.status()["waiting"], 0)

    def test_account_rotation_and_priority_for_waiting_daily_report(self):
        queue = sjtu_model.RequestQueue(self.directory / "fair.sqlite3")
        alpha, beta, daily = ("local-" + digit * 32 for digit in "123")
        now = datetime(2026, 12, 12, 8, 1, tzinfo=timezone(timedelta(hours=8))).timestamp()
        with patch.object(sjtu_model.time, "time", side_effect=lambda: now):
            first = queue._enqueue(alpha)
            self.assertTrue(queue._take(first, 5))
            queue._release(first)
            now += .05
            alice_waiting = queue._enqueue(alpha, tag="a" * 32)
            bob_waiting = queue._enqueue(beta, tag="b" * 32)
            self.assertEqual(queue.position(beta, "b" * 32), 1)
            self.assertEqual(queue.position(alpha, "a" * 32), 2)
            self.assertIsNone(queue.position(alpha, "b" * 32))
            with self.assertRaises(sjtu_model.AccountQueueLimit):
                queue._enqueue(alpha)
            self.assertFalse(queue._take(alice_waiting, 5))
            daily_waiting = queue._enqueue(daily, "daily", "c" * 32)
            self.assertEqual(queue.position(daily, "c" * 32), 1)
            self.assertFalse(queue._take(bob_waiting, 5))
            self.assertTrue(queue._take(daily_waiting, 5))
            queue._release(daily_waiting)
            self.assertTrue(queue._take(bob_waiting, 5))
            queue._release(bob_waiting)
            self.assertTrue(queue._take(alice_waiting, 5))
            self.assertEqual(queue.status()["used"], 4)

    def test_interactive_budget_counts_every_upstream_call_and_expires(self):
        queue = sjtu_model.RequestQueue(self.directory / "budget.sqlite3")
        owner = "local-" + "1" * 32
        now = 1000.0
        with patch.object(sjtu_model.time, "time", side_effect=lambda: now):
            for _ in range(sjtu_model.INTERACTIVE_LIMIT):
                ticket = queue._enqueue(owner)
                self.assertTrue(queue._take(ticket, 5))
                queue._release(ticket)
            with self.assertRaises(sjtu_model.AccountQueueLimit) as denied:
                queue._enqueue(owner)
            self.assertEqual(denied.exception.retry_after, 60)
            scheduled = queue._enqueue(owner, "daily")
            self.assertTrue(queue._take(scheduled, 5))
            queue._release(scheduled)
            now += 61
            self.assertTrue(queue._take(queue._enqueue(owner), 5))

    def test_managed_provider_is_fixed_and_429_retry_is_queued(self):
        key_file = self.directory / "model.key"
        key_file.write_text("unit-test-only", encoding="utf-8")
        endpoint = sjtu_model.BASE_URL + "/chat/completions"
        headers = {"Retry-After": "1"}
        req = httpx.Request("POST", endpoint)
        responses = [
            httpx.Response(429, headers=headers, request=req),
            httpx.Response(200, json={"choices": [{"message": {"content": "OK"}}]}, request=req),
        ]
        with (patch.dict("os.environ", {sjtu_model.KEY_FILE_ENV: str(key_file)}),
              patch.object(ai_summary._AI_CLIENT, "post", side_effect=responses) as post,
              patch.object(ai_summary.api_billing, "price_for", return_value=None),
              patch.object(ai_summary.api_billing, "record_call") as record):
            self.assertEqual(ai_summary.load_cfg()["base_url"], sjtu_model.BASE_URL)
            start = time.monotonic()
            reply = ai_summary._chat_request("https://api.deepseek.com/v1", "wrong", "wrong",
                                             [{"role": "user", "content": "test"}], 32, 5)
            self.assertGreaterEqual(time.monotonic() - start, 0.9)
            self.assertEqual(reply["content"], "OK")
            self.assertEqual(record.call_count, 2)
            for attempt in post.call_args_list:
                self.assertEqual(attempt.args[0], endpoint)
                self.assertEqual(attempt.kwargs["json"]["model"], sjtu_model.MODEL)
                self.assertEqual(attempt.kwargs["headers"]["Authorization"], "Bearer unit-test-only")
            self.assertEqual(sjtu_model.RequestQueue.for_key(key_file).status()["used"], 2)

    def test_missing_managed_key_never_falls_back(self):
        key_file = self.directory / "missing.key"
        with (patch.dict("os.environ", {sjtu_model.KEY_FILE_ENV: str(key_file)}),
              patch.object(ai_summary._AI_CLIENT, "post") as post):
            self.assertEqual(ai_summary.api_key({"api_key": "legacy-configured-key"}), "")
            with self.assertRaises(ValueError):
                ai_summary._chat_request("https://api.deepseek.com/v1", "wrong", "legacy-configured-key",
                                         [], 32, 5)
            post.assert_not_called()

    def test_report_broker_preserves_and_honors_retry_after(self):
        endpoint = sjtu_model.BASE_URL + "/chat/completions"
        limited = httpx.Response(429, headers={"Retry-After": "43", "X-Internal": "discard"},
                                 json={"error": {"code": "account_model_limit"}})
        with (patch.object(sjtu_model, "proxy_enabled", return_value=True),
              patch.object(ai_summary._AI_CLIENT, "post", return_value=limited)):
            forwarded = campus_sandbox._forward(None, {"messages": []}, 10)
        self.assertEqual(forwarded, {"status": 429, "body": {"error": {"code": "account_model_limit"}},
                                     "retry_after": "43"})

        with patch.object(socket, "socket") as connect:
            connect.return_value.__enter__.return_value.makefile.return_value = BytesIO(
                json.dumps(forwarded).encode() + b"\n")
            response = sjtu_model.broker_request("/tmp/fixture.sock", {"messages": []}, 10)
        self.assertEqual(response.headers["Retry-After"], "43")
        self.assertNotIn("X-Internal", response.headers)

        ready = httpx.Response(200, json={"choices": [{"message": {"content": "OK"}}]},
                               request=httpx.Request("POST", endpoint))
        for second in (ready, response):
            with (
                self.subTest(second_status=second.status_code),
                patch.object(sjtu_model, "broker_path", return_value="/tmp/fixture.sock"),
                patch.object(sjtu_model, "broker_request", side_effect=[response, second]) as request,
                patch.object(ai_summary.api_billing, "price_for", return_value=None),
                patch.object(ai_summary.api_billing, "record_call"),
                patch("time.sleep") as sleep,
            ):
                if second.is_success:
                    reply = ai_summary._chat_request(endpoint, sjtu_model.MODEL, "", [], 32, 10)
                    self.assertEqual(reply["content"], "OK")
                else:
                    with self.assertRaises(httpx.HTTPStatusError):
                        ai_summary._chat_request(endpoint, sjtu_model.MODEL, "", [], 32, 10)
                sleep.assert_called_once_with(43)
                self.assertEqual(request.call_count, 2)

    def test_broker_retries_model_queue_timeout_within_report_deadline(self):
        endpoint = sjtu_model.BASE_URL + "/chat/completions"
        request = httpx.Request("POST", endpoint)
        busy = httpx.Response(503, headers={"Retry-After": "3"}, request=request,
                              json={"error": {"code": "model_queue_timeout"}})
        ready = httpx.Response(200, request=request, json={"choices": [{"message": {"content": "OK"}}]})
        for remaining, should_retry in ((400, True), (2, False)):
            with (
                self.subTest(remaining=remaining),
                patch.dict(os.environ, {"NEURODAILY_CAMPUS_REPORT_DEADLINE": str(100 + remaining)}),
                patch.object(ai_summary.time, "monotonic", return_value=100),
                patch.object(sjtu_model, "broker_path", return_value="/tmp/fixture.sock"),
                patch.object(sjtu_model, "broker_request", side_effect=[busy, ready]) as broker,
                patch.object(ai_summary.api_billing, "price_for", return_value=None),
                patch.object(ai_summary.api_billing, "record_call"),
                patch.object(ai_summary.time, "sleep") as sleep,
            ):
                if should_retry:
                    self.assertEqual(ai_summary._chat_request(endpoint, sjtu_model.MODEL, "", [], 32, 10)["content"], "OK")
                    sleep.assert_called_once_with(3)
                else:
                    with self.assertRaises(httpx.HTTPStatusError):
                        ai_summary._chat_request(endpoint, sjtu_model.MODEL, "", [], 32, 10)
                    sleep.assert_not_called()
                self.assertEqual(broker.call_count, 2 if should_retry else 1)

    def test_report_progress_records_a_normalized_summary_failure(self):
        from types import SimpleNamespace
        from neurodaily.cli import _enrich_report
        from neurodaily.campus_run_view import RunProgress, read_progress

        report = self.directory / "fixture.html"
        result = SimpleNamespace(config=SimpleNamespace(output={}), items=[object()], report_locale="zh", topic_status="completed")
        request = httpx.Request("POST", sjtu_model.BASE_URL + "/chat/completions")
        response = httpx.Response(503, request=request, text="provider-only diagnostic")
        error = httpx.HTTPStatusError("Fixture busy", request=request, response=response)
        with (patch.object(sjtu_model, "configured", return_value=True),
              patch.object(ai_summary, "load_cfg", return_value={"model": sjtu_model.MODEL}),
              patch.object(ai_summary, "generate", side_effect=error),
              patch("neurodaily.research_activity.enrich_geography", return_value=True),
              patch("neurodaily.topic_map.enrich_topics", return_value=True)):
            self.assertTrue(_enrich_report(result, {}, RunProgress(str(report))))
        stage = read_progress(report)["stages"]["ai"]
        self.assertEqual((stage["status"], stage["reason"]), ("partial", "model_busy"))

    @unittest.skipUnless(os.name == "posix", "Unix model broker requires a Unix socket")
    def test_broker_keeps_the_server_key_out_of_the_worker_payload(self):
        key = self.directory / "model.key"
        key.write_text("server-test-key", encoding="utf-8")
        endpoint = sjtu_model.BASE_URL + "/chat/completions"
        upstream = httpx.Response(200, json={"choices": [{"message": {"content": "OK"}}]},
                                  request=httpx.Request("POST", endpoint))

        async def exchange():
            async with campus_sandbox.model_gateway(key) as socket:
                return await asyncio.to_thread(
                    sjtu_model.broker_request, socket, {"model": "ignored", "messages": []}, 10)

        with patch.object(ai_summary._AI_CLIENT, "post", return_value=upstream) as request:
            try:
                reply = asyncio.run(exchange())
            except PermissionError:
                self.skipTest("current sandbox blocks Unix sockets")
        self.assertEqual(reply.json()["choices"][0]["message"]["content"], "OK")
        self.assertEqual(request.call_args.args[0], endpoint)
        self.assertEqual(request.call_args.kwargs["json"]["model"], sjtu_model.MODEL)
        self.assertEqual(request.call_args.kwargs["headers"]["Authorization"], "Bearer server-test-key")
        self.assertNotIn("server-test-key", reply.text)
