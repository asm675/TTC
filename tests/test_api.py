import asyncio
import sys
import time
from pathlib import Path

import mongomock
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).parents[1] / "api"))
import main  # noqa: E402

GAP_ARGS = {"minutes": 120, "z": 3.0, "factor": 2.0, "top_n_pairs": 5}


@pytest.fixture
def db(monkeypatch):
    fake = mongomock.MongoClient().db
    monkeypatch.setattr(main, "db", fake)
    return fake


@pytest.fixture
def slack(monkeypatch):
    messages = []

    async def notify(text, blocks=None):
        messages.append(text)
        return {"sent": True}

    monkeypatch.setattr(main, "notify_slack", notify)
    return messages


client = TestClient(main.app)  # no "with", so the scheduler doesn't start


def metric(name, headway, minutes_ago=5, mean=5.0, z=0.0):
    return {
        "_id": name,
        "station_uri": "bloor-yonge_station",
        "route_uri": "line_1_subway",
        "stop_uri": "13864",
        "dep_ts": int(time.time()) - minutes_ago * 60,
        "headway_mins": headway,
        "roll_mean": mean,
        "roll_std": 0.0,
        "z": z,
    }


def test_health_ignores_future_departures(db):
    assert client.get("/health").json()["healthy"] is False
    now = int(time.time())
    db.departures.insert_one({"snapshot_ts": now - 3600, "dep_ts": now + 600})
    db.ttc_raw_snapshots.insert_one({"snapshot_ts": now - 3600})
    assert client.get("/health").json()["healthy"] is False
    db.ttc_raw_snapshots.insert_one({"snapshot_ts": now - 60})
    body = client.get("/health").json()
    assert body["healthy"] is True and body["lag_min"] == 1.0


def test_summary_respects_the_minutes_window(db):
    db.departure_metrics.insert_many(
        [metric("a", 4.0), metric("b", 6.0), metric("c", 50.0, minutes_ago=100)]
    )
    url = "/metrics/headways/summary"
    assert client.get(url, params={"minutes": 30}).json()["avg"] == 5.0
    assert client.get(url, params={"minutes": 180}).json()["count"] == 3


def test_each_gap_is_sent_to_slack_once(db, slack):
    db.departure_metrics.insert_many(
        [
            metric("normal", 5.0),
            metric("late", 15.0, z=24.4),
            metric("first", None, mean=None, z=None),
        ]
    )
    asyncio.run(main.gap_job(**GAP_ARGS))
    asyncio.run(main.gap_job(**GAP_ARGS))
    assert len(slack) == 1 and "15.0m (typ 5.0m, z=24.4)" in slack[0]

    db.departure_metrics.insert_one(metric("later", 12.0, minutes_ago=1, z=17.0))
    asyncio.run(main.gap_job(**GAP_ARGS))
    assert len(slack) == 2 and "15.0m" not in slack[1]


def test_unsent_gap_is_retried(db, monkeypatch):
    async def no_webhook(text, blocks=None):
        return {"sent": False}

    monkeypatch.setattr(main, "notify_slack", no_webhook)
    db.departure_metrics.insert_one(metric("late", 15.0, z=24.4))
    asyncio.run(main.gap_job(**GAP_ARGS))
    assert db.alerts_sent.count_documents({}) == 0


def test_reading_gaps_does_not_notify(db, slack):
    db.departure_metrics.insert_one(metric("late", 15.0, z=24.4))
    body = client.get("/alerts/gap", params={"route": "line_1_subway,other"}).json()
    assert body["alerts"] == 1 and body["ok"] is False
    assert client.get("/alerts/gap", params={"route": "other"}).json()["ok"] is True
    assert slack == []


def test_stale_data_alerts_once_until_it_recovers(db, slack):
    old = int(time.time()) - 3600
    db.ttc_raw_snapshots.insert_one({"snapshot_ts": old})
    asyncio.run(main.freshness_job())
    asyncio.run(main.freshness_job())
    assert len(slack) == 1

    db.ttc_raw_snapshots.insert_one({"snapshot_ts": int(time.time())})
    asyncio.run(main.freshness_job())
    db.ttc_raw_snapshots.delete_many({"snapshot_ts": {"$gt": old}})
    asyncio.run(main.freshness_job())
    assert len(slack) == 2
