import json
import os
import sys

import pytest
from pyspark.sql import SparkSession

import spark_ttc_stream as job

os.environ["PYSPARK_PYTHON"] = sys.executable
START = 1_800_000_000


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def snapshots(trains, polls, stop="north"):
    """What a platform's board shows each minute, given when its trains really leave."""
    for ts in polls:
        minutes = [(t - ts) // 60 for t in trains if t >= ts][:3]
        yield {
            "snapshot_ts": ts,
            "station_uri": "bloor-yonge_station",
            "payload": {
                "uri": "bloor-yonge_station",
                "time": ts,
                "stops": [
                    {
                        "uri": stop,
                        "routes": [
                            {
                                "uri": "line_1_subway",
                                "name": "Line 1",
                                "stop_times": [
                                    {"departure_timestamp": ts + m * 60, "shape": stop}
                                    for m in minutes
                                ],
                            }
                        ],
                    }
                ],
            },
        }


def run(spark, messages):
    raw = spark.createDataFrame([(json.dumps(m),) for m in messages], ["value"])
    _, departures = job.parse_stream(raw, job.schemas())
    rows = job.headway_metrics(departures).orderBy("stop_uri", "snapshot_ts").collect()
    return [row.asDict() for row in rows]


def minutes(count, step=60):
    return range(START, START + count * 60, step)


def test_repeated_polls_and_opposite_directions_do_not_distort_headways(spark):
    north = [START + 30 + i * 300 for i in range(10)]
    south = [t + 60 for t in north]
    rows = run(
        spark,
        [*snapshots(north, minutes(40)), *snapshots(south, minutes(40), "south")],
    )
    headways = [r["headway_mins"] for r in rows if r["headway_mins"] is not None]
    assert len(headways) == 14
    assert set(headways) == {5.0}
    assert not any(r["anomaly"] for r in rows)


def test_long_gap_is_flagged_even_after_perfectly_even_trains(spark):
    trains = [START + 30 + i * 300 for i in range(8)]
    trains += [trains[-1] + 900, trains[-1] + 1200]
    rows = run(spark, snapshots(trains, minutes(60)))
    assert [r["headway_mins"] for r in rows if r["anomaly"]] == [15.0]


def test_minute_rounding_alone_is_not_an_anomaly(spark):
    trains = [START + 10 + i * 215 for i in range(20)]  # every 3 min 35 s
    rows = run(spark, snapshots(trains, minutes(60)))
    assert len(rows) >= 14
    assert not any(r["anomaly"] for r in rows)


def test_overnight_closure_is_not_a_headway(spark):
    evening = [START + 30 + i * 300 for i in range(4)]
    morning = [t + 6 * 3600 for t in evening]
    polls = [*minutes(18), *(t + 6 * 3600 for t in minutes(18))]
    trains_seen = [
        s
        for part in (evening, morning)
        for s in snapshots(part, [p for p in polls if part[0] - 60 <= p <= part[-1]])
    ]
    rows = run(spark, trains_seen)
    assert max(r["headway_mins"] or 0 for r in rows) == 5.0


def test_raw_documents_carry_the_snapshot_time_and_a_stable_id(spark):
    message = next(snapshots([START + 60], [START]))
    raw = spark.createDataFrame([(json.dumps(message),)], ["value"])
    raw_json, departures = job.parse_stream(raw, job.schemas())
    row = raw_json.first()
    assert (row["_id"], row["snapshot_ts"]) == (f"bloor-yonge_station:{START}", START)
    assert departures.select("snapshot_dt").first()[0] is not None


def test_frozen_predictions_do_not_count_a_train_twice(spark):
    # Recorded on Line 2 westbound: the board stuck at "7, 8" before the train came.
    boards = ["0,7,8", "7,8,18", "7,8,17", "4,7,8", "4,7,8", "3,7,8", "2,7,8", "1,7,8"]
    boards += ["0,7,8", "7,8,12", "6,8,11", "5,7,10"]
    messages = []
    for i, board in enumerate(boards):
        ts = START + i * 60
        message = next(snapshots([ts], [ts]))
        route = message["payload"]["stops"][0]["routes"][0]
        route["stop_times"] = [
            {"departure_timestamp": ts + int(m) * 60, "shape": "west"}
            for m in board.split(",")
        ]
        messages.append(message)
    assert [r["headway_mins"] for r in run(spark, messages)] == [None, 8.0]
