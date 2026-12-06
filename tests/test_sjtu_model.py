import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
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
