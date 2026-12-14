import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import httpx

from neurodaily import ai_summary, sjtu_model


class ProxyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.queue = sjtu_model.RequestQueue(self.root / "queue.sqlite3")

    async def exchange(self, handler, operation, *, queue_key=""):
        from neurodaily.sjtu_proxy import create_proxy

        app = create_proxy(self.queue, "test-key", transport=httpx.MockTransport(handler), queue_key=queue_key)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://proxy") as client:
                await operation(client)

    async def test_account_limits_and_queue_positions_use_trusted_metadata(self):
        owner = "local-" + "1" * 32
        headers = {sjtu_model.QUEUE_OWNER_HEADER: owner, sjtu_model.QUEUE_REQUEST_HEADER: "f" * 32}

        async def upstream(request):
            self.assertNotIn(sjtu_model.QUEUE_KEY_HEADER, request.headers)
            return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})

        async def requests(client):
            body = {"model": "deepseek-chat", "messages": []}
            self.assertEqual((await client.post("/v1/chat/completions", json=body, headers=headers)).status_code, 403)
            headers[sjtu_model.QUEUE_KEY_HEADER] = "private-test-queue-key"
            self.assertEqual((await client.post("/v1/chat/completions", json=body, headers=headers)).status_code, 200)
            refused = await client.post("/v1/chat/completions", json=body, headers=headers)
            self.assertEqual(refused.status_code, 429)
            self.assertGreater(int(refused.headers["Retry-After"]), 0)
            headers[sjtu_model.QUEUE_LANE_HEADER] = "daily"
            self.assertEqual((await client.post("/v1/chat/completions", json=body, headers=headers)).status_code, 200)

        with patch.object(sjtu_model, "INTERACTIVE_LIMIT", 1):
            await self.exchange(upstream, requests, queue_key="private-test-queue-key")

    async def test_request_diagnostics_include_upstream_status_without_private_data(self):
        owner = "local-" + "a" * 32

        async def upstream(_request):
            return httpx.Response(422, text="private provider response")

        async def client_flow(client):
            reply = await client.post("/v1/chat/completions", headers={
                sjtu_model.QUEUE_KEY_HEADER: "private-queue-key",
                sjtu_model.QUEUE_OWNER_HEADER: owner,
            }, json={"model": "deepseek-chat", "messages": [{"role": "user", "content": "private prompt"}]})
            self.assertEqual(reply.status_code, 422)

        with self.assertLogs("uvicorn.error", level="INFO") as logs:
            await self.exchange(upstream, client_flow, queue_key="private-queue-key")
        events = [json.loads(row.getMessage().removeprefix("NeuroDaily model request ")) for row in logs.records]
        self.assertEqual([event["event"] for event in events], ["dispatch", "finish"])
        self.assertEqual(events[0]["id"], events[1]["id"])
        self.assertEqual(events[1]["upstream_status"], 422)
        for private in (owner, "private-queue-key", "private prompt", "private provider response", "test-key"):
            self.assertNotIn(private, str(logs.output))

    async def test_broken_upstream_payload_with_http_200_is_logged_as_an_error(self):
        async def upstream(_request):
            return httpx.Response(200, text="<html>private gateway response</html>")

        async def client_flow(client):
            response = await client.post("/v1/chat/completions", json={"model": "deepseek-chat", "messages": []})
            self.assertEqual(response.status_code, 502)
            self.assertEqual(response.json()["error"]["code"], "upstream_invalid_response")
            self.assertNotIn("private gateway response", response.text)

        with self.assertLogs("uvicorn.error", level="INFO") as logs:
            await self.exchange(upstream, client_flow)
        completion = json.loads(logs.records[-1].getMessage().removeprefix("NeuroDaily model request "))
        self.assertEqual((completion["upstream_status"], completion["outcome"]), (200, "upstream_error"))

    async def test_upstream_retry_after_is_handled_for_streaming(self):
        started = []

        async def upstream(request):
            started.append(time.monotonic())
            self.assertEqual(request.headers["Authorization"], "Bearer test-key")
            if len(started) == 1:
                return httpx.Response(429, headers={"Retry-After": "1"})
            return httpx.Response(200, text='data: {"choices":[]}\n\ndata: [DONE]\n\n',
                                  headers={"Content-Type": "text/event-stream"})

        async def client_flow(client):
            reply = await client.post("/v1/chat/completions", json={
                "model": "deepseek-chat", "messages": [], "stream": True,
            })
            self.assertEqual(reply.status_code, 200)
            self.assertIn("data: [DONE]", reply.text)
            self.assertGreaterEqual(started[1] - started[0], .95)
            self.assertEqual((await client.get("/health")).json()["used"], 2)

        await self.exchange(upstream, client_flow)

    async def test_queue_deadline_is_bounded_and_ticket_is_released(self):
        async def upstream(_request):
            self.fail("Should not dispatch without quota")

        async def client_flow(client):
            self.queue.defer("60")
            reply = await asyncio.wait_for(client.post("/v1/chat/completions",
                json={"model": "deepseek-chat", "messages": []}), timeout=1)
            self.assertEqual(reply.status_code, 503)
            self.assertIn("Retry-After", reply.headers)
            self.assertEqual(reply.json()["error"]["code"], "model_queue_timeout")
            self.assertEqual((await client.get("/health")).json()["waiting"], 0)

        with patch.object(sjtu_model, "PROXY_WAIT_SECONDS", .1):
            await self.exchange(upstream, client_flow)

    async def test_concurrent_callers_share_one_rolling_limit(self):
        started = []

        async def upstream(_request):
            started.append(time.monotonic())
            return httpx.Response(200, json={"choices": []})

        async def client_flow(client):
            responses = await asyncio.gather(*(client.post("/v1/chat/completions",
                json={"model": "deepseek-chat", "messages": []}) for _ in range(6)))
            self.assertTrue(all(response.status_code == 200 for response in responses))
            for index in range(2, len(started)):
                self.assertGreaterEqual(started[index] - started[index - 2], .19)

        with (patch.object(sjtu_model, "REQUEST_LIMIT", 2), patch.object(sjtu_model, "WINDOW_SECONDS", .2),
              patch.object(sjtu_model, "POLL_SECONDS", .01)):
            await self.exchange(upstream, client_flow)

    async def test_cancelled_request_does_not_leave_a_waiting_ticket(self):
        async def upstream(_request):
            self.fail("Cancelled model request must not be sent")

        async def client_flow(client):
            self.queue.defer("60")
            caller = asyncio.create_task(client.post("/v1/chat/completions",
                json={"model": "deepseek-chat", "messages": []}))
            for _ in range(100):
                if self.queue.status()["waiting"] == 1:
                    break
                await asyncio.sleep(.01)
            self.assertEqual(self.queue.status()["waiting"], 1)
            caller.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await caller
            self.assertEqual(self.queue.status()["waiting"], 0)

        await self.exchange(upstream, client_flow)

    async def test_long_upstream_cooldown_returns_retry_after_instead_of_stalling(self):
        attempts = 0

        async def upstream(_request):
            nonlocal attempts
            attempts += 1
            return httpx.Response(429, headers={"Retry-After": "120"})

        async def client_flow(client):
            response = await asyncio.wait_for(client.post("/v1/chat/completions",
                json={"model": "deepseek-chat", "messages": []}), timeout=2)
            self.assertEqual(response.status_code, 503)
            self.assertGreaterEqual(int(response.headers["Retry-After"]), 119)
            self.assertEqual(attempts, 1)

        await self.exchange(upstream, client_flow)

    async def test_json_format_rejection_retains_the_workbench_fallback_signal(self):
        from neurodaily.optimization import _rejects_json_format

        async def upstream(_request):
            return httpx.Response(422, json={"error": "response_format is not allowed", "detail": "provider-only"})

        async def client_flow(client):
            response = await client.post("/v1/chat/completions", json={
                "model": "deepseek-chat", "messages": [], "response_format": {"type": "json_object"},
            })
            with self.assertRaises(httpx.HTTPStatusError) as error:
                response.raise_for_status()
            self.assertTrue(_rejects_json_format(error.exception))
            self.assertNotIn("provider-only", response.text)

        await self.exchange(upstream, client_flow)

    def test_managed_client_uses_proxy_without_access_to_the_real_key(self):
        payload = {"choices": [{"message": {"content": "ok"}}]}
        with (patch.dict("os.environ", {"NEURODAILY_SJTU_PROXY": "1"}),
              patch.object(sjtu_model, "credential", side_effect=AssertionError("client read provider key")),
              patch.object(ai_summary._AI_CLIENT, "post",
                           return_value=httpx.Response(200, json=payload,
                               request=httpx.Request("POST", "http://127.0.0.1:18091/v1/chat/completions"))) as post,
              patch.object(ai_summary.api_billing, "record_call")):
            reply = ai_summary._chat_request("https://api.deepseek.com/v1", "wrong", "other-key", [], 32, 5)
            self.assertEqual(reply["content"], "ok")
            self.assertEqual(post.call_args.args[0], "http://127.0.0.1:18091/v1/chat/completions")
            self.assertNotIn("other-key", str(post.call_args))

    def test_only_the_fixed_model_proxy_bypasses_the_private_host_guard(self):
        transport = ai_summary._ModelTransport()
        self.addCleanup(transport.close)
        proxy = httpx.Request("POST", sjtu_model.PROXY_BASE_URL + "/chat/completions")
        other = httpx.Request("POST", "http://127.0.0.1:18090/v1/chat/completions")
        with patch.dict("os.environ", {sjtu_model.PROXY_ENV: "1", "NEURODAILY_AI_PRIVATE_HOSTS": ""}):
            self.assertEqual(transport._addresses(proxy, "127.0.0.1", 18091), ("127.0.0.1",))
            with self.assertRaises(ValueError):
                transport._addresses(other, "127.0.0.1", 18090)
