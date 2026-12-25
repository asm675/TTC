"""Checks the running stack from end to end. CI runs it after `docker compose up`."""

import json
import subprocess
import time
import urllib.request

API = "http://localhost:8000"
GAP_JOB = "import asyncio, main; asyncio.run(main.gap_job(120, 3.0, 2.0, 5))"


def compose(*args):
    return subprocess.run(
        ["docker", "compose", *args], check=True, capture_output=True, text=True
    ).stdout


def get(path):
    with urllib.request.urlopen(API + path, timeout=10) as response:
        return json.load(response)


def wait_for(description, check, timeout=240):
    deadline = time.time() + timeout
    while True:
        try:
            result = check()
        except OSError as error:
            result, description = None, f"{description} ({error})"
        if result:
            print("ok:", description, "->", result, flush=True)
            return result
        if time.time() > deadline:
            raise SystemExit(f"FAILED: {description}")
        time.sleep(3)


def topic_size():
    lines = compose("exec", "-T", "redpanda", "rpk", "topic", "describe", "-p", "ttc.raw.snapshots")
    return int(lines.strip().splitlines()[-1].split()[-1])


wait_for("health reports fresh data", lambda: get("/health")["healthy"])
wait_for(
    "headway summary",
    lambda: (s := get("/metrics/headways/summary"))["count"] > 10 and s,
)
wait_for("simulated delay is flagged", lambda: get("/alerts/gap")["gaps"])
jobs = get("/alerts/scheduler")
assert jobs["running"] and len(jobs["jobs"]) == 2, jobs

for _ in range(2):
    compose("exec", "-T", "api", "python", "-c", GAP_JOB)
messages = [l for l in compose("logs", "slack").splitlines() if "Headway anomalies" in l]
assert len(messages) == 1, messages
print("ok: Slack was told once ->", messages[0], flush=True)

before = topic_size()
compose("rm", "--stop", "--force", "redpanda")
compose("up", "--detach", "--no-deps", "--wait", "redpanda")
assert topic_size() == before > 0, (before, topic_size())
print("ok: Kafka kept", before, "messages after its container was recreated")
