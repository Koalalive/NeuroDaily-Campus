#!/usr/bin/env python3
"""Follow the campus model proxy's request metadata and rolling quota."""

import argparse
from datetime import datetime
from http.client import HTTPConnection, HTTPException
import json
import re
import subprocess
from threading import Event, Thread


PREFIX = "NeuroDaily model request "
MODELS = {"deepseek-chat", "deepseek-reasoner", "qwen"}
OUTCOMES = {"ok", "cancelled", "disconnected", "rate_limited", "account_rate_limited",
            "queue_timeout", "queue_unavailable", "upstream_error", "upstream_timeout", "stream_interrupted"}


def request_line(row):
    message = row.get("MESSAGE")
    if not isinstance(message, str):
        return None
    before, marker, data = message.partition(PREFIX)
    if not marker or before.strip() not in {"", "INFO:"}:
        return None
    try:
        event = json.loads(data)
        timestamp = datetime.fromtimestamp(int(row["__REALTIME_TIMESTAMP"]) / 1_000_000)
        model, request_id = event["model"], event["id"]
        lane, attempt = event["lane"], event["attempt"]
        if (model not in MODELS or lane not in {"interactive", "daily"} or attempt not in (1, 2)
                or not re.fullmatch(r"[a-f0-9]{16}", request_id)):
            return None
        mode = "stream" if event.get("stream") is True else "json"
        label = f"{timestamp:%Y-%m-%d %H:%M:%S}  {request_id}  {model}  {lane}/{mode}  attempt={attempt}"
        if event["event"] == "dispatch":
            return f"{label}  dispatch  wait={int(event['wait_ms'])}ms"
        if event["event"] == "finish" and event["outcome"] in OUTCOMES:
            status = event.get("upstream_status")
            status_text = str(status) if type(status) is int and 100 <= status <= 599 else "-"
            duration = event.get("upstream_ms")
            duration_text = f"{int(duration)}ms" if duration is not None else "-"
            return (f"{label}  {event['outcome']}  upstream_http={status_text}"
                    f"  upstream={duration_text}  total={int(event['total_ms'])}ms")
    except (KeyError, TypeError, ValueError, OSError, OverflowError):
        return None
    return None


def quota_line():
    connection = HTTPConnection("127.0.0.1", 18091, timeout=2)
    try:
        connection.request("GET", "/health")
        response = connection.getresponse()
        if response.status != 200:
            return f"quota unavailable (HTTP {response.status})"
        status = json.loads(response.read(8192))
        return (f"quota {int(status['used'])}/{int(status['limit'])} in {int(status['window'])}s"
                f" | queued {int(status['waiting'])} | running {int(status['active'])}"
                f" | retry after {int(status['retry_after'])}s")
    except (HTTPException, OSError, KeyError, TypeError, ValueError):
        return "quota unavailable"
    finally:
        connection.close()


def follow_quota(stop):
    previous = ""
    while not stop.is_set():
        current = quota_line()
        if current != previous:
            print(f"{datetime.now():%Y-%m-%d %H:%M:%S}  {current}", flush=True)
            previous = current
        stop.wait(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="print a snapshot and recent requests, then exit")
    parser.add_argument("--lines", type=int, default=10, help="number of recent request events (default: 10)")
    args = parser.parse_args()
    if not 0 <= args.lines <= 1000:
        parser.error("--lines must be between 0 and 1000")
    command = ["journalctl", "--no-pager", "--unit=neurodaily-model-proxy.service",
               f"--grep={PREFIX}", "--output=json", f"--lines={args.lines}"]
    if not args.once:
        command.append("--follow")
    stop = Event()
    worker = None
    if args.once:
        print(quota_line(), flush=True)
        if args.lines == 0:
            return 0
    else:
        worker = Thread(target=follow_quota, args=(stop,), daemon=True)
        worker.start()
    try:
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as journal:
            try:
                for line in journal.stdout:
                    try:
                        display = request_line(json.loads(line))
                    except (AttributeError, ValueError):
                        continue
                    if display:
                        print(display, flush=True)
                return journal.wait()
            except KeyboardInterrupt:
                journal.terminate()
                return 0
    finally:
        stop.set()
        if worker is not None:
            worker.join()


if __name__ == "__main__":
    raise SystemExit(main())
