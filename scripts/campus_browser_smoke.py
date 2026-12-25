"""Run the optional Playwright checks against a disposable loopback workspace."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory

import uvicorn


async def smoke(root: Path) -> int:
    # Keep the actual app and browser independent of machine or campus credentials.
    for key in list(os.environ):
        if key.startswith("NEURODAILY_") or key.endswith("_API_KEY"):
            del os.environ[key]
    os.environ.update(HOME=str(root), NEURODAILY_HOME=str(root / "home"), NEURODAILY_NO_OPEN="1")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from neurodaily.campus import create_campus_app

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
        app = create_campus_app(root / "data", origin, local_auth=True)
        server = uvicorn.Server(uvicorn.Config(app, access_log=False, log_level="warning"))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            for _ in range(200):
                if task.done():
                    await task
                    raise RuntimeError("The local browser fixture stopped during startup")
                if server.started:
                    break
                await asyncio.sleep(.05)
            else:
                raise TimeoutError("Local browser fixture failed to start")
            browser = await asyncio.create_subprocess_exec("node", str(Path(__file__).with_suffix(".cjs")), origin)
            try:
                return await asyncio.wait_for(browser.wait(), 90)
            finally:
                if browser.returncode is None:
                    browser.kill()
                    await browser.wait()
        finally:
            server.should_exit = True
            await task


if __name__ == "__main__":
    with TemporaryDirectory(prefix="nd-browser-") as directory:
        raise SystemExit(asyncio.run(smoke(Path(directory))))
