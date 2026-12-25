"""
TTC Producer: polls the TTC next-train service and publishes wrapped snapshots to Kafka.

Run with REPLAY_FILE set to publish recorded snapshots instead of polling.
"""

from confluent_kafka import Producer
from dotenv import load_dotenv
import requests, json, time, os, logging
from typing import Any, Dict, List

load_dotenv(dotenv_path=".env")
API_URL = os.getenv(
    "TTC_API_URL", "https://ntas.ttc.ca/api/ntas/get-next-train-time"
).rstrip("/")
BROKER = os.getenv("BROKER", "localhost:19092")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL") or 60)
REPLAY_FILE = os.getenv("REPLAY_FILE", "")
TOPIC = "ttc.raw.snapshots"
STATION = "bloor-yonge_station"
PLATFORMS = ("13863", "13864", "13755", "13756")  # Line 1 N/S, Line 2 W/E

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def fetch_platform(stop_code: str) -> List[Dict[str, Any]]:
    """
    Fetches the next trains for one platform.

    Returns:
        list: One entry per line, or an empty list when no trains are predicted.

    Raises:
        requests.exceptions.RequestException: If the request fails or isn't JSON.
    """
    response = requests.get(
        f"{API_URL}/{stop_code}", timeout=15, headers={"User-Agent": "ttc-mvp/0.1"}
    )
    response.raise_for_status()
    return response.json()


def build_snapshot(responses: Dict[str, List[Dict[str, Any]]], ts: int) -> Dict[str, Any]:
    """
    Wraps the platform responses in one station snapshot.

    The service gives whole minutes until each train ("2, 5, 10"), which become
    Unix timestamps relative to the time of the poll.

    Args:
        responses (dict): Stop code to the service's response for that platform.
        ts (int): Unix time of the poll.
    """
    stops = []
    for stop_code, lines in responses.items():
        routes = []
        for line in lines:
            minutes = [int(m) for m in (line.get("nextTrains") or "").split(",") if m.strip()]
            routes.append(
                {
                    "uri": f"line_{line['line']}_subway",
                    "name": f"Line {line['line']}",
                    "stop_times": [
                        {"departure_timestamp": ts + m * 60, "shape": line.get("directionText")}
                        for m in minutes
                    ],
                }
            )
        stops.append({"uri": stop_code, "routes": routes})
    return {
        "snapshot_ts": ts,
        "station_uri": STATION,
        "payload": {"uri": STATION, "time": ts, "stops": stops},
    }


def poll_station() -> Dict[str, Any]:
    """
    Polls every platform. A platform that fails is left out of the snapshot.

    Raises:
        RuntimeError: If every platform failed, so stale data is never hidden.
    """
    ts = int(time.time())
    responses = {}
    for stop_code in PLATFORMS:
        try:
            responses[stop_code] = fetch_platform(stop_code)
        except requests.exceptions.RequestException as error:
            logging.warning("platform %s failed: %s", stop_code, error)
    if not responses:
        raise RuntimeError("every platform request failed")
    return build_snapshot(responses, ts)


def load_replay(path: str, now: int) -> List[Dict[str, Any]]:
    """Loads recorded snapshots, moved in time so that the last one happened at `now`."""
    with open(path, encoding="utf-8") as file:
        snapshots = [json.loads(line) for line in file if line.strip()]
    shift = now - snapshots[-1]["snapshot_ts"]
    for snapshot in snapshots:
        snapshot["snapshot_ts"] += shift
        snapshot["payload"]["time"] += shift
        for stop in snapshot["payload"]["stops"]:
            for route in stop["routes"]:
                for stop_time in route["stop_times"]:
                    stop_time["departure_timestamp"] += shift
    return snapshots


def on_delivery(error, message) -> None:
    if error:
        logging.error("snapshot was not delivered: %s", error)


def publish(producer: Producer, snapshot: Dict[str, Any]) -> None:
    """Queues one snapshot, keyed by station so that snapshots stay in order."""
    producer.produce(
        TOPIC, key=STATION, value=json.dumps(snapshot), on_delivery=on_delivery
    )
    producer.poll(0)


def main():
    producer = Producer(
        {"bootstrap.servers": BROKER, "acks": "all", "enable.idempotence": True}
    )

    if REPLAY_FILE:
        snapshots = load_replay(REPLAY_FILE, int(time.time()))
        for snapshot in snapshots:
            publish(producer, snapshot)
        if producer.flush(60):
            raise SystemExit("replay failed: Kafka did not accept every snapshot")
        logging.info("replayed %d snapshots to %s", len(snapshots), TOPIC)
        return

    # Trains are told apart by comparing consecutive polls, so polls can't be far apart.
    if not 20 <= POLL_INTERVAL <= 60:
        raise SystemExit("POLL_INTERVAL must be between 20 and 60 seconds")

    while True:
        started = time.monotonic()
        try:
            publish(producer, poll_station())
            producer.flush(10)
            logging.info("published one snapshot to %s", TOPIC)
        except Exception:
            logging.exception("poll failed, trying again at the next interval")
        time.sleep(max(0, POLL_INTERVAL - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
