import pytest
import requests

import Producer

BOARD = [
    {"line": "1", "nextTrains": "0, 5, 10", "directionText": "Southbound", "stopCode": "13864"}
]


def test_minutes_become_departure_times():
    snapshot = Producer.build_snapshot({"13864": BOARD}, ts=1000)
    route = snapshot["payload"]["stops"][0]["routes"][0]
    assert route["uri"] == "line_1_subway"
    assert [t["departure_timestamp"] for t in route["stop_times"]] == [1000, 1300, 1600]


def test_closed_station_still_gives_a_snapshot():
    snapshot = Producer.build_snapshot(
        {"13864": [], "13863": [{"line": "1", "nextTrains": ""}]}, ts=1000
    )
    assert snapshot["snapshot_ts"] == 1000
    assert snapshot["payload"]["stops"][1]["routes"][0]["stop_times"] == []


def test_one_failed_platform_is_skipped_but_total_failure_raises(monkeypatch):
    def fetch(stop_code):
        if stop_code in failing:
            raise requests.exceptions.ConnectionError("down")
        return BOARD

    monkeypatch.setattr(Producer, "fetch_platform", fetch)
    failing = {"13864"}
    stops = Producer.poll_station()["payload"]["stops"]
    assert len(stops) == 3 and "13864" not in {s["uri"] for s in stops}

    failing = set(Producer.PLATFORMS)
    with pytest.raises(RuntimeError):
        Producer.poll_station()


def test_replay_moves_every_time_to_now(tmp_path):
    import json

    path = tmp_path / "replay.jsonl"
    lines = [json.dumps(Producer.build_snapshot({"13864": BOARD}, ts)) for ts in (1000, 1060)]
    path.write_text("\n".join(lines) + "\n")
    first, last = Producer.load_replay(str(path), now=9000)
    assert (first["snapshot_ts"], last["snapshot_ts"]) == (8940, 9000)
    times = last["payload"]["stops"][0]["routes"][0]["stop_times"]
    assert [t["departure_timestamp"] for t in times] == [9000, 9300, 9600]
