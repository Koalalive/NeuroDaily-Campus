#!/usr/bin/env python3
"""Measure the campus app on an isolated loopback listener with disposable data."""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import random
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

import httpx


REPORT = "neurodaily_campus_20260101T010000Z-0123456789abcdef.html"


def launch_fixture(root: Path, listener: socket.socket, users: int, report_mib: int) -> None:
    import uvicorn
    from neurodaily import campus
    from neurodaily.campus_accounts import Accounts, _password_hash
    from neurodaily.campus_sharing import ReportInvites, invite_digest

    async def simulated_report(*args, **kwargs):
        await asyncio.sleep(120)

    def blocked_model(*args, **kwargs):
        raise RuntimeError("The load fixture cannot call a model provider")

    campus._generate_report = simulated_report
    campus.campus_sandbox._forward = blocked_model
    data = root / "data"
    data.mkdir(mode=0o700)
    sample = root / "sample.html"
    paragraph = "<p>Example research record for an isolated load test.</p>\n"
    sample.write_text('<!doctype html><meta name="nd-report-profile" content="neuro"><title>Example report</title>' +
                      paragraph * (report_mib * 1024**2 // len(paragraph)), encoding="utf-8")
    fake_key = root / "fixture-model-key"
    fake_key.write_text("fixture-only", encoding="utf-8")
    fake_key.chmod(0o600)
    os.environ[campus.sjtu_model.KEY_FILE_ENV] = str(fake_key)
    workspaces = []
    for number in range(users):
        name = "local-" + secrets.token_hex(16)
        workspace = data / name
        (workspace / "output").mkdir(parents=True)
        os.link(sample, workspace / "output" / REPORT)
        (workspace / "settings.json").write_text('{"scheduled":{"enabled":false}}', encoding="utf-8")
        workspaces.append(name)

    password = secrets.token_urlsafe(24)
    salt = secrets.token_bytes(16)
    identities = Accounts(data)
    digest = _password_hash(password, salt)
    with closing(sqlite3.connect(identities.path)) as db, db:
        db.executemany("INSERT INTO accounts VALUES (?,?,?,?)",
                       [(f"load-{i:05}", value, salt, digest) for i, value in enumerate(workspaces[:100])])

    stores = []
    token_store = campus._ExpiringTokens

    def capture_store(ttl, capacity):
        store = token_store(ttl, capacity)
        if ttl == 8 * 3600:
            stores.append(store)
        return store

    origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
    campus._ExpiringTokens = capture_store
    app = campus.create_campus_app(data, origin, local_auth=True, sandbox=False)
    campus._ExpiringTokens = token_store
    readers, = stores
    scope = hashlib.sha256(json.dumps([origin, True, "", None]).encode()).hexdigest()
    code = ReportInvites(data).rotate(workspaces[0], "neuro")
    (root / "fixture.json").write_text(json.dumps({
        "owner_tokens": [identities.issue_session(scope, workspace, "") for workspace in workspaces],
        "viewer_tokens": [readers.issue(invite_digest(code)) for _ in range(150)],
        "code": code, "password": password, "report_bytes": sample.stat().st_size,
        "owner_cookie": campus.TUNNEL_SESSION_COOKIE, "viewer_cookie": campus.TUNNEL_SHARE_COOKIE,
    }), encoding="utf-8")
    uvicorn.Server(uvicorn.Config(app, access_log=False, log_level="warning")).run(sockets=[listener])


def summarize(rows, elapsed=None):
    sorted_times = sorted(duration for _, duration in rows)
    metric = {"requests": len(rows), "statuses": dict(Counter(str(status) for status, _ in rows))}
    for percentile in (50, 95, 99):
        metric[f"p{percentile}_ms"] = round(sorted_times[math.ceil(len(rows) * percentile / 100) - 1] * 1000, 1)
    if elapsed:
        metric.update(seconds=round(elapsed, 2), rps=round(len(rows) / elapsed, 1))
    return metric


async def browsing(port, tokens, cookie, seconds, role):
    paths = ("/api/reports", "/desktop", "/settings?ui=1", "/history?ui=1") if role == "owner" else ("/share/reports",)
    launched = time.monotonic()
    end = launched + seconds
    rows = []
    jitter = random.Random(1206)

    async def read_page(reader, writer, path, token):
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                     f"Cookie: {cookie}={token}\r\nConnection: keep-alive\r\n\r\n".encode())
        await writer.drain()
        head = await reader.readuntil(b"\r\n\r\n")
        lines = head.split(b"\r\n")
        status = int(lines[0].split()[1])
        length = next((int(line.split(b":", 1)[1]) for line in lines
                       if line.lower().startswith(b"content-length:")), None)
        if length is None:
            raise ValueError("Missing response length")
        await reader.readexactly(length)
        return status

    async def browser(index, token, offset):
        due = launched + offset
        visit = 0
        reader = writer = None
        try:
            while due < end:
                await asyncio.sleep(max(0, due - time.monotonic()))
                if time.monotonic() >= end:
                    return
                choices = [paths[0]]
                if len(paths) > 1 and (index + visit) % 10 == 0:
                    choices.append(paths[1 + (index + visit // 10) % (len(paths) - 1)])
                for path in choices:
                    started = time.monotonic()
                    try:
                        if writer is None:
                            reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), 5)
                        status = await asyncio.wait_for(read_page(reader, writer, path, token), 5)
                    except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ValueError):
                        status = "io_or_timeout"
                        if writer is not None:
                            writer.close()
                        reader = writer = None
                    rows.append((status, time.monotonic() - started))
                visit += 1
                due = max(due + 2, time.monotonic())
        finally:
            if writer is not None:
                writer.close()

    await asyncio.gather(*(browser(index, token, jitter.random() * 2) for index, token in enumerate(tokens)))
    return {"scenario": role + "_browsing", "users": len(tokens), **summarize(rows, time.monotonic() - launched)}


async def benchmark(port: int, fixture: dict, users: int, guests: int, seconds: int) -> list[dict]:
    origin = f"http://127.0.0.1:{port}"
    owners, viewers = fixture["owner_tokens"], fixture["viewer_tokens"]
    result = []
    async with httpx.AsyncClient(base_url=origin, headers={"Origin": origin}, trust_env=False, timeout=90,
                                 limits=httpx.Limits(max_connections=120)) as client:
        reply = await client.post("/share/open", data={"code": fixture["code"]})
        assert reply.status_code == 303
        assert (await client.get("/share/reports/" + REPORT)).status_code == 200
        assert (await client.get("/api/config")).status_code == 401
        assert (await client.post("/api/run")).status_code == 401
        assert (await client.post("/api/report-sharing")).status_code == 401
        client.cookies.clear()

        async def timed(method, path, cookie=None, token=None, data=None):
            start = time.monotonic()
            headers = {"Cookie": f"{cookie}={token}"} if token else {}
            try:
                response = await client.request(method, path, headers=headers, data=data)
                status = response.status_code
            except httpx.HTTPError:
                status = "io_or_timeout"
            return status, time.monotonic() - start

        result.extend(await asyncio.gather(
            browsing(port, owners[:users], fixture["owner_cookie"], seconds, "owner"),
            browsing(port, viewers[:guests], fixture["viewer_cookie"], seconds, "guest"),
        ))
        reports = await asyncio.gather(*(timed("GET", "/share/reports/" + REPORT,
                                         fixture["viewer_cookie"], token) for token in viewers[:20]))
        result.append({"scenario": "guest_report_burst", "users": 20, "report_bytes": fixture["report_bytes"],
                       **summarize(reports)})
        search = await asyncio.gather(*(timed("POST", "/api/run", fixture["owner_cookie"], token)
                                        for token in owners[:110]))
        result.append({"scenario": "search_admission", "users": 110, **summarize(search)})
        login = await asyncio.gather(*(timed("POST", "/auth/login", data={
            "username": f"load-{i:05}", "password": fixture["password"],
        }) for i in range(100)))
        result.append({"scenario": "login_burst", "users": 100, **summarize(login)})
        assert (await client.delete("/api/report-sharing",
                headers={"Cookie": f"{fixture['owner_cookie']}={owners[0]}"})).status_code == 200
        assert (await client.get("/share/reports/" + REPORT,
                headers={"Cookie": f"{fixture['viewer_cookie']}={viewers[0]}"})).status_code == 404
    return result


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "_fixture":
        launch_fixture(Path(sys.argv[2]), socket.socket(fileno=int(sys.argv[3])), int(sys.argv[4]), int(sys.argv[5]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--users", type=int, default=500, choices=range(110, 2201), metavar="110..2200")
    parser.add_argument("--guests", type=int, default=100, choices=range(1, 151), metavar="1..150")
    parser.add_argument("--seconds", type=int, default=60, choices=range(10, 181), metavar="10..180")
    parser.add_argument("--report-mib", type=int, default=5, choices=range(1, 9))
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="nd-campus-load-") as directory, socket.socket() as listener:
        root = Path(directory)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        server = subprocess.Popen([sys.executable, __file__, "_fixture", directory, str(listener.fileno()),
                                   str(options.users), str(options.report_mib)], pass_fds=(listener.fileno(),),
                                  env={**{key: os.environ[key] for key in ("PATH", "LANG", "TZ") if key in os.environ},
                                       "HOME": directory, "NEURODAILY_HOME": directory,
                                       "PYTHONPATH": str(Path(__file__).resolve().parents[1])})
        listener.close()
        try:
            for _ in range(120):
                if server.poll() is not None:
                    raise RuntimeError("Could not start the load fixture")
                try:
                    response = httpx.get(f"http://127.0.0.1:{port}/", timeout=.5, trust_env=False)
                    if response.status_code == 200:
                        break
                except httpx.HTTPError:
                    time.sleep(.15)
            else:
                raise RuntimeError("Timed out waiting for the load fixture")
            results = asyncio.run(benchmark(port, json.loads((root / "fixture.json").read_bytes()),
                                            options.users, options.guests, options.seconds))
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
    output = json.dumps({"scope": "isolated loopback fixture", "model_calls": 0, "scenarios": results}, indent=2)
    if options.output:
        options.output.write_text(output + "\n", encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
