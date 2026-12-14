"""Linux report sandbox and the private model gateway used by its workers."""

import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile

import httpx

from . import sjtu_model


SANDBOX_SOCKET = "/run/neurodaily-model.sock"
_MAX_REPORT_SIZE = 128 * 1024 * 1024


def geography_cache(workspace: Path) -> Path | None:
    """Only the current account's dedicated cache can outlive the worker."""
    cache = workspace / "cache" / "geography"
    try:
        for path in (workspace, cache.parent, cache):
            if path.is_symlink():
                return None
            path.mkdir(mode=0o700, exist_ok=True)
        return cache
    except OSError:
        return None


def report_command(args: list[str], workspace: Path, broker: str | None, *,
                   geo_cache: Path | None = None) -> list[str]:
    binary = shutil.which("bwrap")
    if not binary or not sys.platform.startswith("linux"):
        raise RuntimeError("Linux report sandbox requires bubblewrap")
    cmd = [binary, "--unshare-user", "--unshare-pid", "--unshare-ipc", "--unshare-uts",
           "--new-session", "--die-with-parent", "--cap-drop", "ALL",
           "--ro-bind", "/usr", "/usr", "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"]
    for name in ("/bin", "/sbin", "/lib", "/lib64"):
        path = Path(name)
        if path.is_symlink():
            cmd.extend(("--symlink", os.readlink(path), name))
        elif path.is_dir():
            cmd.extend(("--ro-bind", name, name))
    for name in ("/etc/resolv.conf", "/etc/hosts", "/etc/nsswitch.conf", "/etc/ssl/certs"):
        cmd.extend(("--ro-bind-try", name, name))
    if Path(sys.prefix) != Path(sys.base_prefix):
        cmd.extend(("--ro-bind", sys.prefix, sys.prefix))
    cmd.extend(("--bind", str(workspace), str(workspace), "--chdir", str(workspace)))
    if geo_cache is not None:
        cmd.extend(("--bind", str(geo_cache), str(workspace / "output" / "geography_cache")))
    if broker:
        cmd.extend(("--ro-bind", broker, SANDBOX_SOCKET))
    return [*cmd, "--", *args]


def publish_report(source: Path, target: Path, previous: tuple | None,
                   *, limit: int = _MAX_REPORT_SIZE, interim_only: bool = False) -> tuple | None:
    """Copy a worker's atomically published report without following worker-controlled links."""
    try:
        directory = os.open(source.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            descriptor = os.open(source.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        finally:
            os.close(directory)
    except OSError:
        return previous
    info = os.fstat(descriptor)
    revision = (info.st_ino, info.st_mtime_ns, info.st_size)
    if revision == previous or not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= limit:
        os.close(descriptor)
        return previous
    with os.fdopen(descriptor, "rb") as source_file:
        if interim_only:
            header = source_file.read(2048)
            if b'data-campus-state="base"' not in header:
                return previous
            source_file.seek(0)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as destination:
            temporary = Path(destination.name)
            try:
                remaining = info.st_size
                while remaining and (block := source_file.read(min(1024 * 1024, remaining))):
                    destination.write(block)
                    remaining -= len(block)
                if remaining or os.fstat(descriptor).st_mtime_ns != info.st_mtime_ns:
                    return previous
                destination.close()
                temporary.replace(target)
                return revision
            finally:
                temporary.unlink(missing_ok=True)


def _forward(key_file: Path | None, payload: dict, timeout: int) -> dict:
    from .ai_summary import _AI_CLIENT

    payload = {key: value for key, value in payload.items()
               if key in {"messages", "temperature", "max_tokens", "response_format"}}
    payload["model"] = sjtu_model.MODEL

    def send(key):
        response = _AI_CLIENT.post(sjtu_model.BASE_URL + "/chat/completions",
                                   headers={"Authorization": f"Bearer {key}"}, json=payload, timeout=timeout)
        response.raise_for_status()
        return response

    try:
        if sjtu_model.proxy_enabled():
            response = _AI_CLIENT.post(sjtu_model.PROXY_BASE_URL + "/chat/completions",
                                       headers=sjtu_model.proxy_headers(timeout), json=payload,
                                       timeout=sjtu_model.proxy_timeout(timeout))
        elif key_file is not None:
            response = sjtu_model.request_with_quota(key_file, timeout, send)
        else:
            return {"status": 503, "body": {}}
    except httpx.HTTPStatusError as exc:
        response = exc.response
        body = {}
    except httpx.PoolTimeout:
        return {"status": 429, "body": {}}
    except (OSError, ValueError, httpx.RequestError):
        return {"status": 502, "body": {}}
    else:
        try:
            body = response.json()
        except ValueError:
            if response.is_success:
                return {"status": 502, "body": {}}
            body = {}
    result = {"status": response.status_code, "body": body}
    if retry_after := response.headers.get("Retry-After"):
        result["retry_after"] = retry_after
    return result


@asynccontextmanager
async def model_gateway(key_file: Path | None, *, owner: str = "", lane: str = "interactive", slots=None):
    slots = slots if slots is not None else asyncio.Semaphore(16)

    async def handle(reader, writer):
        try:
            try:
                frame = await asyncio.wait_for(reader.readline(), timeout=5)
                request = json.loads(frame)
                payload, timeout = request["payload"], request["timeout"]
                if (not isinstance(payload, dict) or not isinstance(payload.get("messages"), list)
                        or type(timeout) is not int or not 1 <= timeout <= 120):
                    raise ValueError
                if slots.locked():
                    response = {"status": 429, "body": {}}
                else:
                    async with slots:
                        with sjtu_model.model_identity(owner, lane):
                            response = await asyncio.to_thread(_forward, key_file, payload, timeout)
            except (asyncio.TimeoutError, KeyError, ValueError, TypeError):
                response = {"status": 400, "body": {}}
            encoded = json.dumps(response).encode()
            if len(encoded) > sjtu_model.MAX_BROKER_OUTPUT:
                encoded = b'{"status":502,"body":{}}'
            writer.write(encoded + b"\n")
            await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    with tempfile.TemporaryDirectory(prefix="nd-model-", dir="/tmp") as directory:
        socket_path = str(Path(directory) / "gateway.sock")
        server = await asyncio.start_unix_server(handle, path=socket_path, limit=sjtu_model.MAX_BROKER_INPUT)
        os.chmod(socket_path, 0o600)
        async with server:
            yield socket_path
