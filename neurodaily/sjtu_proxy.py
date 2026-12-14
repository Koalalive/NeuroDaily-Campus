"""Loopback OpenAI-compatible proxy for the shared campus model quota."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import json
import logging
import secrets
import sqlite3
import time

import httpx
from fastapi import FastAPI, Request
from starlette.background import BackgroundTask
from starlette.responses import JSONResponse, Response, StreamingResponse

from . import sjtu_model


LOG = logging.getLogger(__name__)
REQUEST_LOG = logging.getLogger("uvicorn.error")
MODELS = (sjtu_model.MODEL, "deepseek-reasoner", "qwen")
MAX_BODY = 2 * 1024**2


def _error(status: int, code: str, message: str, retry_after: int = 0) -> JSONResponse:
    headers = {"Retry-After": str(retry_after)} if retry_after else {}
    return JSONResponse({"error": {"code": code, "message": message, "type": code}},
                        status_code=status, headers=headers)


def _request_event(event: str, **metadata):
    REQUEST_LOG.info("NeuroDaily model request %s", json.dumps(
        {"event": event, **metadata}, separators=(",", ":")))


async def _chunks(response: httpx.Response, deadline: float):
    iterator = response.aiter_bytes()
    size = 0
    while True:
        try:
            chunk = await asyncio.wait_for(anext(iterator), max(0, deadline - time.monotonic()))
        except StopAsyncIteration:
            return
        size += len(chunk)
        if size > sjtu_model.MAX_BROKER_OUTPUT:
            raise ValueError("Model response too large")
        if chunk:
            yield chunk


async def relay_to_proxy(request: Request):
    """Keep an older local model route compatible with the shared proxy."""
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_BODY:
            return _error(413, "request_too_large", "模型请求过大")
        body.extend(chunk)
    client = httpx.AsyncClient(trust_env=False,
                               timeout=httpx.Timeout(sjtu_model.proxy_timeout(120), connect=5))
    try:
        outbound = client.build_request("POST", sjtu_model.PROXY_BASE_URL + "/chat/completions",
                                        headers={"Content-Type": "application/json", **sjtu_model.proxy_headers(120)},
                                        content=body)
        response = await client.send(outbound, stream=True)
    except (httpx.RequestError, asyncio.CancelledError) as exc:
        await asyncio.shield(client.aclose())
        if isinstance(exc, asyncio.CancelledError):
            raise
        return _error(503, "model_proxy_unavailable", "模型代理暂不可用，请稍后重试", 5)

    async def close():
        try:
            await response.aclose()
        finally:
            await client.aclose()

    async def relay():
        try:
            async for chunk in response.aiter_bytes():
                yield chunk
        finally:
            await asyncio.shield(close())

    headers = {"Cache-Control": "no-store", "X-Accel-Buffering": "no"}
    if delay := response.headers.get("Retry-After"):
        headers["Retry-After"] = delay
    return StreamingResponse(relay(), status_code=response.status_code, headers=headers,
                             media_type=response.headers.get("Content-Type", "application/json"),
                             background=BackgroundTask(close))


def create_proxy(queue: sjtu_model.RequestQueue, key: str, *, transport=None, queue_key="") -> FastAPI:
    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(trust_env=False, transport=transport, follow_redirects=False) as client:
            app.state.client = client
            yield

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/health")
    async def health():
        try:
            status = await asyncio.to_thread(queue.status)
        except sqlite3.Error:
            return _error(503, "model_queue_unavailable", "模型队列暂不可用", 5)
        return {**status, "ok": True, "available": True, "window": sjtu_model.WINDOW_SECONDS}

    @app.get("/v1/models")
    async def models():
        return {"object": "list", "data": [{"id": name, "object": "model", "owned_by": "sjtu"} for name in MODELS]}

    def identity(request):
        owner = request.headers.get(sjtu_model.QUEUE_OWNER_HEADER, "")
        lane = request.headers.get(sjtu_model.QUEUE_LANE_HEADER, "interactive")
        tag = request.headers.get(sjtu_model.QUEUE_REQUEST_HEADER, "")
        provided = request.headers.get(sjtu_model.QUEUE_KEY_HEADER, "")
        if queue_key or owner or lane != "interactive" or tag:
            if not queue_key or not secrets.compare_digest(provided.encode(), queue_key.encode()):
                return None
        return (owner, lane, tag) if sjtu_model.valid_queue_identity(owner, lane, tag) else None

    @app.get("/v1/queue")
    async def waiting_position(request: Request):
        client_identity = identity(request)
        if not client_identity or not client_identity[0] or not client_identity[2]:
            return _error(403, "invalid_queue_identity", "模型队列身份无效")
        owner, _, tag = client_identity
        return {"position": await asyncio.to_thread(queue.position, owner, tag)}

    async def busy():
        try:
            status = await asyncio.to_thread(queue.status)
            delay = max(1, status["retry_after"])
        except sqlite3.Error:
            delay = 5
        return _error(503, "model_queue_timeout", "模型繁忙，排队超时或队列已满，请稍后重试", delay)

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        client_identity = identity(request)
        if client_identity is None:
            return _error(403, "invalid_queue_identity", "模型队列身份无效")
        owner, lane, tag = client_identity
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BODY:
                return _error(413, "request_too_large", "模型请求过大")
            body.extend(chunk)
        try:
            payload = json.loads(body)
            if (not isinstance(payload, dict) or payload.get("model") not in MODELS
                    or not isinstance(payload.get("messages"), list)):
                raise ValueError
            timeout = int(request.headers.get(sjtu_model.PROXY_TIMEOUT_HEADER, sjtu_model.PROXY_MAX_UPSTREAM_SECONDS))
            timeout = max(1, min(timeout, sjtu_model.PROXY_MAX_UPSTREAM_SECONDS))
        except (ValueError, TypeError):
            return _error(400, "invalid_request", "模型或请求格式无效")

        queued_at = time.monotonic()
        deadline = queued_at + sjtu_model.PROXY_WAIT_SECONDS
        request_info = {"id": secrets.token_hex(8), "model": payload["model"], "lane": lane,
                        "stream": payload.get("stream") is True}
        for attempt in (1, 2):
            attempt_queued_at = time.monotonic()
            lease = AsyncExitStack()
            handed_off = False
            started = None
            upstream_status = None
            outcome = "cancelled"

            def finish(result):
                elapsed = time.monotonic()
                _request_event("finish", **request_info, attempt=attempt, outcome=result,
                               upstream_status=upstream_status, total_ms=int((elapsed - queued_at) * 1000),
                               upstream_ms=int((elapsed - started) * 1000) if started is not None else None)

            try:
                await lease.enter_async_context(queue.proxy_turn(
                    timeout, deadline, request.is_disconnected, owner=owner, lane=lane, tag=tag,
                ))
                started = time.monotonic()
                upstream_deadline = started + timeout
                _request_event("dispatch", **request_info, attempt=attempt,
                               wait_ms=int((started - attempt_queued_at) * 1000))
                client = request.app.state.client
                outbound = client.build_request("POST", sjtu_model.BASE_URL + "/chat/completions",
                    headers={"Authorization": f"Bearer {key}"}, json=payload,
                    timeout=httpx.Timeout(timeout, connect=min(timeout, 10)))
                response = await asyncio.wait_for(client.send(outbound, stream=True), timeout)
                lease.push_async_callback(response.aclose)
                upstream_status = response.status_code

                if response.status_code == 429:
                    outcome = "rate_limited"
                    delay = await asyncio.to_thread(queue.defer, response.headers.get("Retry-After"))
                    if attempt == 2 or time.monotonic() + delay >= deadline:
                        return await busy()
                    continue
                if response.status_code >= 400:
                    outcome = "upstream_error"
                    if response.status_code in (400, 422) and "response_format" in payload:
                        try:
                            prefix = await asyncio.wait_for(anext(response.aiter_bytes(2000), b""), timeout=2)
                        except (asyncio.TimeoutError, httpx.RequestError):
                            prefix = b""
                        hint = prefix.lower()
                        if any(field in hint for field in (b"response_format", b"json_object")) and any(
                            reason in hint for reason in (b"not support", b"unsupported", b"unknown",
                                                          b"not allowed", b"extra_forbidden", b"unrecognized")
                        ):
                            return _error(response.status_code, "unsupported_response_format",
                                          "Upstream response_format is not supported")
                    status = response.status_code if response.status_code < 500 else 502
                    return _error(status, "upstream_error", "交大模型服务未能完成请求")
                if response.status_code != 200:
                    outcome = "upstream_error"
                    return _error(502, "upstream_error", "交大模型返回意外状态")

                if payload.get("stream") is True and "text/event-stream" in response.headers.get("Content-Type", ""):
                    async def relay():
                        result = "cancelled"
                        try:
                            async for chunk in _chunks(response, upstream_deadline):
                                yield chunk
                            result = "ok"
                        except (asyncio.TimeoutError, httpx.HTTPError, ValueError):
                            result = "stream_interrupted"
                            LOG.warning("Campus model stream ended before completion")
                            error = {"error": {"code": "upstream_stream_interrupted", "message": "模型响应中断，请重试"}}
                            yield ("\n\ndata: " + json.dumps(error, ensure_ascii=False) + "\n\n").encode()
                        finally:
                            finish(result)
                            await asyncio.shield(lease.aclose())

                    reply = StreamingResponse(relay(), media_type="text/event-stream",
                                              headers={"X-Accel-Buffering": "no", "Cache-Control": "no-store"},
                                              background=BackgroundTask(lease.aclose))
                    handed_off = True
                    return reply
                data = bytearray()
                async for chunk in _chunks(response, upstream_deadline):
                    data.extend(chunk)
                try:
                    completion = json.loads(data)
                except (ValueError, RecursionError):
                    completion = None
                if not isinstance(completion, dict) or not isinstance(completion.get("choices"), list):
                    outcome = "upstream_error"
                    return _error(502, "upstream_invalid_response", "交大模型返回了无效的回复")
                outcome = "ok"
                return Response(bytes(data), media_type="application/json")
            except sjtu_model.AccountQueueLimit as exc:
                outcome = "account_rate_limited"
                return _error(429, "account_model_limit", "当前账号的模型请求过多，请稍后重试", exc.retry_after)
            except httpx.PoolTimeout:
                outcome = "queue_timeout"
                return await busy()
            except ConnectionAbortedError:
                outcome = "disconnected"
                return _error(499, "client_disconnected", "模型调用已取消")
            except (asyncio.TimeoutError, httpx.TimeoutException):
                outcome = "upstream_timeout"
                return _error(504, "upstream_timeout", "交大模型响应超时，请稍后重试")
            except sqlite3.Error:
                outcome = "queue_unavailable"
                return _error(503, "model_queue_unavailable", "模型队列暂不可用", 5)
            except (httpx.RequestError, ValueError):
                outcome = "upstream_error"
                return _error(502, "upstream_error", "无法取得交大模型响应")
            finally:
                if not handed_off:
                    finish(outcome)
                    await asyncio.shield(lease.aclose())
        return await busy()

    return app


def from_environment() -> FastAPI:
    path = sjtu_model.key_path()
    if path is None or not (key := sjtu_model.credential(path)):
        raise RuntimeError("请为模型代理配置私有的交大密钥文件")
    return create_proxy(sjtu_model.RequestQueue.for_key(path), key, queue_key=sjtu_model.queue_credential())
