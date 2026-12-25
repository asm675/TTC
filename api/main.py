from fastapi import FastAPI, Query
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient, DESCENDING
from pymongo.errors import PyMongoError
from dotenv import load_dotenv
import logging, os
import httpx
from contextlib import asynccontextmanager
from apscheduler.schedulers.asyncio import AsyncIOScheduler


load_dotenv(dotenv_path=".env")
mongo_uri = os.getenv("MONGODB_URI") or "mongodb://localhost:27017"
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "").strip()
client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
db = client[os.getenv("MONGO_DB", "transit_project")]
log = logging.getLogger("uvicorn.error")

scheduler = AsyncIOScheduler(
    job_defaults={
        "coalesce": True,
        "misfire_grace_time": 120,
        "max_instances": 1,
    }
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not scheduler.running:
        try:
            db.departures.create_index("snapshot_ts")
            db.departure_metrics.create_index("dep_ts")
            db.ttc_raw_snapshots.create_index("snapshot_ts")
        except PyMongoError as error:
            log.warning("could not create indexes: %s", error)
        # schedule jobs
        scheduler.add_job(
            freshness_job,
            "interval",
            minutes=3,
            kwargs={"minutes_threshold": 15},
            misfire_grace_time=60,
        )
        scheduler.add_job(
            gap_job,
            "interval",
            minutes=5,
            kwargs={"minutes": 120, "z": 3.0, "factor": 2.0, "top_n_pairs": 5},
            misfire_grace_time=120,
        )
        scheduler.start()
    app.state.scheduler = scheduler
    try:
        yield
    finally:
        # shutdown
        if scheduler and scheduler.running:
            scheduler.shutdown(wait=False)


app = FastAPI(title="TTC Streaming API", version="1.0.0", lifespan=lifespan)


@app.get("/")
def root():
    return {"ok": True}


def data_lag_min() -> Optional[float]:
    """Minutes since the newest snapshot was taken, or None if there are none yet."""
    latest = db.ttc_raw_snapshots.find_one(
        {"snapshot_ts": {"$ne": None}}, sort=[("snapshot_ts", DESCENDING)]
    )
    if not latest:
        return None
    return round((_now_utc().timestamp() - latest["snapshot_ts"]) / 60, 1)


@app.get("/health")
def get_health(thresh_min: int = Query(10, ge=1, le=1440)):
    """
    Pipeline freshness check, based on when the newest snapshot was taken. Predicted
    departure times are in the future, so they can't show that data stopped arriving.

    Args:
        thresh_min (int, optional): Staleness threshold, if the newest snapshot is older than this, endpoint declares the system unhealthy. Defaults to 10.
    """
    lag_min = data_lag_min()
    latest = db.departures.find_one(
        sort=[("snapshot_ts", DESCENDING)],
        projection={"_id": 0, "dep_ts": 1, "station_uri": 1, "route_uri": 1},
    )
    return {
        "healthy": lag_min is not None and lag_min <= thresh_min,
        "lag_min": lag_min,
        "latest": latest,
    }


@app.get("/metrics/headways/summary")
def headway_summary(
    station: Optional[str] = None,
    route: Optional[str] = None,
    minutes: int = Query(180, ge=1, le=10080),
):
    """
    Quick summary stats of headways over a recent window. It shows count, average, p95, and
    a simple gap_rate(share of headways >= 2x average)

    Args:
        station (Optional[str], optional): restrict the window to a specific station. Defaults to None.
        route (Optional[str], optional): restricts the window to a specific route. Defaults to None.
        minutes (int, optional): the look-back window length. Defaults to 180.

    Returns:
        Dict: Summary Stats listed above.
    """
    since = int((_now_utc() - timedelta(minutes=minutes)).timestamp())

    q: Dict[str, Any] = {"dep_ts": {"$gte": since}, "headway_mins": {"$ne": None}}
    if station:
        q["station_uri"] = station
    if route:
        q["route_uri"] = route

    vals = sorted(
        r["headway_mins"]
        for r in db.departure_metrics.find(q, {"_id": 0, "headway_mins": 1})
    )
    if not vals:
        return {"count": 0, "avg": None, "p95": None, "gap_rate": None}

    avg = sum(vals) / len(vals)
    return {
        "count": len(vals),
        "avg": round(avg, 2),
        "p95": vals[int(0.95 * (len(vals) - 1))],
        "gap_rate": round(sum(v >= 2 * avg for v in vals) / len(vals), 3),
    }


async def notify_slack(text: str, blocks: Optional[List[Dict[str, Any]]] = None):
    """Send a notification message to Slack via webhook.

    Args:
        text: The message text to send. Used as fallback text and notification preview.
        blocks: Optional list of Slack Block Kit blocks for rich message formatting.

    Returns:
        dict: A dictionary with 'sent' status and optional 'reason' if not sent.
              Returns {"sent": False, "reason": "no webhook configured"} if webhook URL is missing.
              Returns {"sent": True} on successful delivery.

    Raises:
        httpx.HTTPStatusError: If the Slack API returns an error status code.
    """
    if not SLACK_WEBHOOK_URL:
        return {"sent": False, "reason": "no webhook configured"}
    payload: Dict[str, Any] = {"text": text}
    if blocks:
        payload["blocks"] = blocks
    async with httpx.AsyncClient(timeout=10) as client_http:
        r = await client_http.post(SLACK_WEBHOOK_URL, json=payload)
        r.raise_for_status()
    return {"sent": True}


# --- small helpers ---
def _now_utc():
    return datetime.now(timezone.utc)


def _split(values: Optional[List[str]]) -> List[str]:
    """Accepts both ?route=a&route=b and ?route=a,b."""
    return [v for value in values or [] for v in value.split(",") if v]


# --- freshness alert ---
@app.get("/alerts/freshness")
def alert_freshness(minutes_threshold: int = Query(15, ge=1, le=240)):
    """
    Report whether data has stopped arriving. Reads only; freshness_job notifies Slack.

    Args:
        minutes_threshold: Maximum acceptable age in minutes for the newest snapshot.
                          Must be between 1 and 240. Defaults to 15 minutes.
    """
    lag_min = data_lag_min()
    return {
        "ok": lag_min is not None and lag_min <= minutes_threshold,
        "lag_min": lag_min,
    }


async def freshness_job(minutes_threshold: int = 15):
    """Notify Slack once when data goes stale, and again only after it has recovered."""
    state = alert_freshness(minutes_threshold)
    if state["ok"]:
        db.alerts_sent.delete_one({"_id": "freshness"})
        return
    if db.alerts_sent.find_one({"_id": "freshness"}):
        return
    text = (
        ":warning: *Freshness*: no snapshots have arrived yet."
        if state["lag_min"] is None
        else f"🚨 *Freshness*: newest snapshot is {state['lag_min']} min old "
        f"(threshold {minutes_threshold})."
    )
    if (await notify_slack(text))["sent"]:
        db.alerts_sent.insert_one({"_id": "freshness", "sent_at": _now_utc()})


# --- headway/gap alert ---
def find_gaps(
    stations: List[str],
    routes: List[str],
    minutes: int,
    z: float,
    factor: float,
    top_n_pairs: int,
) -> List[Dict[str, Any]]:
    """Departures whose headway is far from what was typical on that platform."""
    since_sec = int((_now_utc() - timedelta(minutes=minutes)).timestamp())
    q: Dict[str, Any] = {
        "dep_ts": {"$gte": since_sec},
        "headway_mins": {"$ne": None},
        "roll_mean": {"$ne": None},
    }
    if stations:
        q["station_uri"] = {"$in": stations}
    if routes:
        q["route_uri"] = {"$in": routes}
    if not stations and not routes:
        pairs = db.departure_metrics.aggregate(
            [
                {"$match": {"dep_ts": {"$gte": since_sec}}},
                {
                    "$group": {
                        "_id": {"s": "$station_uri", "r": "$route_uri"},
                        "cnt": {"$sum": 1},
                    }
                },
                {"$sort": {"cnt": -1}},
                {"$limit": top_n_pairs},
            ]
        )
        q["$or"] = [
            {"station_uri": p["_id"]["s"], "route_uri": p["_id"]["r"]} for p in pairs
        ] or [{}]

    return [
        r
        for r in db.departure_metrics.find(q).sort([("dep_ts", 1)])
        if abs(r["z"]) >= z or r["headway_mins"] >= factor * r["roll_mean"]
    ]


@app.get("/alerts/gap")
def alert_gap(
    station: Optional[List[str]] = Query(None),
    route: Optional[List[str]] = Query(None),
    minutes: int = Query(120, ge=5, le=1440),
    z: float = Query(3.0, ge=2.0, le=5.0),
    factor: float = Query(2.0, ge=1.2, le=5.0),
    top_n_pairs: int = Query(5, ge=1, le=20),
):
    """
    Detect headway (time between departures) anomalies. Reads only; gap_job notifies Slack.

    Args:
        station: Station URI(s) to filter by
        route: Route URI(s) to filter by
        minutes: Time window to look back (5-1440 minutes)
        z: Z-score threshold for statistical anomaly detection (2.0-5.0)
        factor: Multiplier of typical headway to consider as anomaly (1.2-5.0)
        top_n_pairs: Number of top station-route pairs to analyze if no filters provided
    """
    gaps = find_gaps(_split(station), _split(route), minutes, z, factor, top_n_pairs)
    return {"ok": not gaps, "alerts": len(gaps), "gaps": gaps[-10:]}


async def gap_job(minutes: int, z: float, factor: float, top_n_pairs: int):
    """Notify Slack about headway anomalies that haven't been reported before."""
    gaps = find_gaps([], [], minutes, z, factor, top_n_pairs)
    sent = {
        d["_id"] for d in db.alerts_sent.find({"_id": {"$in": [g["_id"] for g in gaps]}})
    }
    new = [g for g in gaps if g["_id"] not in sent]
    if not new:
        return

    lines = [
        f"• `{datetime.fromtimestamp(g['dep_ts'], tz=timezone.utc).isoformat()}` — "
        f"{g['station_uri']} / {g['route_uri']} / {g['stop_uri']}: "
        f"{g['headway_mins']:.1f}m (typ {g['roll_mean']:.1f}m, z={g['z']:.1f})"
        for g in new
    ]
    # keep message compact (last 10)
    text = f"🔔 *Headway anomalies* — {len(new)} new\n" + "\n".join(lines[-10:])
    if (await notify_slack(text))["sent"]:
        db.alerts_sent.insert_many([{"_id": g["_id"], "sent_at": _now_utc()} for g in new])


@app.get("/alerts/scheduler")
def scheduler_info():
    """
    Get information about the background scheduler and its jobs.

        Retrieves the current state of the APScheduler instance, including whether
        it's running and details about all scheduled jobs.

    Returns:
            dict: A dictionary containing:
                - running (bool): Whether the scheduler is currently running.
                - jobs (list): List of job dictionaries, each containing:
                    - id (str): Unique job identifier.
                    - trigger (str): String representation of the job's trigger.
                    - next_run_time (str|None): ISO format datetime of next execution, or None.
                - note (str): Only present if scheduler is not attached to app state.

        Notes:
            - Returns {"running": False, "jobs": [], "note": "scheduler not attached"}
              if no scheduler is found in app.state.
    """
    s = getattr(app.state, "scheduler", None)
    if not s:
        return {"running": False, "jobs": [], "note": "scheduler not attached"}
    jobs = []
    for j in s.get_jobs():
        jobs.append(
            {
                "id": j.id,
                "trigger": str(j.trigger),
                "next_run_time": (
                    j.next_run_time.isoformat() if j.next_run_time else None
                ),
            }
        )
    return {"running": s.running, "jobs": jobs}
