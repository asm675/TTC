import os
from pyspark.sql import SparkSession, functions as F, types as T, Window as W

ROLLING_TRAINS = 10  # departures in the rolling window
MIN_HISTORY = 5  # headways needed before the rolling stats mean anything
MAX_POLL_GAP_SEC = 180  # after a longer silence, departures may have been missed
NEARLY_DUE_SEC = 90  # a train further away than this can't have left yet
LOOKBACK_SEC = 3 * 3600  # stored history that is read back for the rolling window
# Each departure is known to the nearest minute, so a headway (the difference of two)
# varies by about 60 / sqrt(6) seconds even when trains run perfectly evenly.
ROUNDING_STD_MIN = 0.41


def get_cfg():
    return {
        "BROKER": os.getenv("BROKER", "redpanda:9092"),
        "MONGODB_URI": os.getenv("MONGODB_URI", "mongodb://localhost:27017"),
        "DB_NAME": os.getenv("MONGO_DB", "transit_project"),
        "RAW_COLL": os.getenv("RAW_COLL", "ttc_raw_snapshots"),
        "DER_COLL": os.getenv("DER_COLL", "departures"),
        "MET_COLL": os.getenv("MET_COLL", "departure_metrics"),
        "CHK_DIR": os.getenv("CHK_DIR", os.path.abspath("./chk")),
        "TOPIC": "ttc.raw.snapshots",
    }


def build_spark():
    spark = (
        SparkSession.builder.appName("ttc-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka_stream(spark, broker, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("kafka.security.protocol", "PLAINTEXT")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def schemas():
    """
    Define nested Spark schemas for parsing transit departure data.

        Creates a hierarchical schema structure that matches the JSON format of transit
        data containing stations, stops, routes, and scheduled departure times.

        Returns:
            StructType: The outer schema with fields:
                - snapshot_ts (LongType): Unix timestamp when the data snapshot was taken
                - station_uri (StringType): Station identifier URI
                - payload (StructType): Nested structure containing:
                    - uri (StringType): Payload URI identifier
                    - time (LongType): Payload timestamp
                    - stops (ArrayType): Array of stop objects, each containing:
                        - uri (StringType): Stop identifier
                        - routes (ArrayType): Array of route objects, each containing:
                            - uri (StringType): Route identifier
                            - name (StringType): Route display name
                            - stop_times (ArrayType): Array of scheduled times, each with:
                                - departure_timestamp (LongType): Unix departure timestamp
                                - shape (StringType): Route shape/direction identifier
    """
    schema = T.StructType(
        [
            T.StructField("uri", T.StringType(), True),
            T.StructField("time", T.LongType(), True),
            T.StructField(
                "stops",
                T.ArrayType(
                    T.StructType(
                        [
                            T.StructField("uri", T.StringType(), True),
                            T.StructField(
                                "routes",
                                T.ArrayType(
                                    T.StructType(
                                        [
                                            T.StructField("uri", T.StringType(), True),
                                            T.StructField("name", T.StringType(), True),
                                            T.StructField(
                                                "stop_times",
                                                T.ArrayType(
                                                    T.StructType(
                                                        [
                                                            T.StructField(
                                                                "departure_timestamp",
                                                                T.LongType(),
                                                                True,
                                                            ),
                                                            T.StructField(
                                                                "shape",
                                                                T.StringType(),
                                                                True,
                                                            ),
                                                        ]
                                                    )
                                                ),
                                            ),
                                        ]
                                    )
                                ),
                            ),
                        ]
                    )
                ),
            ),
        ]
    )
    outer_schema = T.StructType(
        [
            T.StructField("snapshot_ts", T.LongType(), True),
            T.StructField("station_uri", T.StringType(), True),
            T.StructField("payload", schema, True),
        ]
    )
    return outer_schema


def parse_stream(raw_df, outer_schema):
    """
    Parse raw streaming transit data into structured departure records.

    Takes a raw DataFrame from a streaming source and transforms it into two DataFrames:
    one preserving the raw JSON and another with parsed, flattened departure information.
    The function explodes nested arrays of stops, routes, and stop_times, filters for
    subway routes. Every document gets a deterministic _id, so a retried batch
    overwrites its own documents instead of adding duplicates.

    Args:
        raw_df: Input DataFrame with a 'value' column containing JSON transit data.
        outer_schema: Spark StructType schema defining the structure of the JSON payload,
                     expected to contain snapshot_ts, station_uri, and nested payload data.

    Returns:
        tuple: A pair of DataFrames (raw_json, df) where:
            - raw_json: DataFrame with columns '_id', 'raw_json' (string),
              'snapshot_ts' (Unix timestamp) and 'ingest_ts' (timestamp).
            - df: Flattened DataFrame with columns:
                - _id: Platform, route, snapshot and position of the train
                - uri: Transit URI identifier
                - time: Original time field
                - snapshot_ts: Unix timestamp of the snapshot
                - snapshot_dt: Snapshot time as a UTC timestamp
                - station_uri: Station identifier
                - stop_uri: Stop identifier
                - route_uri: Route identifier (filtered to end with '_subway')
                - route_name: Human-readable route name
                - train_no: Position in the platform's list of next trains, from 0
                - dep_ts: Predicted departure timestamp
                - shape: Route shape identifier
                - ts: Processing timestamp
    """

    value = F.col("value").cast("string")
    raw_json = raw_df.select(
        F.concat_ws(
            ":",
            F.get_json_object(value, "$.station_uri"),
            F.get_json_object(value, "$.snapshot_ts"),
        ).alias("_id"),
        value.alias("raw_json"),
        F.get_json_object(value, "$.snapshot_ts").cast("long").alias("snapshot_ts"),
        F.current_timestamp().alias("ingest_ts"),
    )
    # departures (derived)
    parsed = F.from_json(value, outer_schema).alias("msg")
    df = (
        raw_df.select(parsed)
        .select("msg.snapshot_ts", "msg.station_uri", "msg.payload.*")
        .select(
            "uri",
            "time",
            "snapshot_ts",
            "station_uri",
            F.explode("stops").alias("stop"),
        )
        .select(
            "uri",
            "time",
            "snapshot_ts",
            "station_uri",
            F.col("stop.uri").alias("stop_uri"),
            F.explode("stop.routes").alias("route"),
        )
        .filter(F.col("route.uri").endswith("_subway"))
        .select(
            "uri",
            "time",
            "snapshot_ts",
            "station_uri",
            "stop_uri",
            F.col("route.uri").alias("route_uri"),
            F.col("route.name").alias("route_name"),
            F.posexplode("route.stop_times").alias("train_no", "st"),
        )
        .select(
            F.concat_ws(":", "stop_uri", "route_uri", "snapshot_ts", "train_no").alias(
                "_id"
            ),
            "uri",
            "time",
            "snapshot_ts",
            F.timestamp_seconds("snapshot_ts").alias("snapshot_dt"),
            "station_uri",
            "stop_uri",
            "route_uri",
            "route_name",
            "train_no",
            F.col("st.departure_timestamp").alias("dep_ts"),
            F.col("st.shape").alias("shape"),
            F.current_timestamp().alias("ts"),
        )
    )
    return raw_json, df


def mongo_options(cfg, coll):
    return {
        "connection.uri": cfg["MONGODB_URI"],
        "database": cfg["DB_NAME"],
        "collection": coll,
    }


def headway_metrics(departures):
    """
    Turn predicted departures into one row per train that left, with its headway.

    Each snapshot repeats predictions for trains that earlier snapshots already
    listed, so predictions can't be compared directly. Instead, each platform's
    snapshots are compared in order: once the next train looks more like the
    previous snapshot's second train than its first, the first train has left,
    provided it was nearly due (the service's predictions sometimes freeze).
    Its last prediction becomes its departure time.

    Args:
        departures: Batch DataFrame of flattened departures (see parse_stream).

    Returns:
        DataFrame: headway_mins, rolling mean and standard deviation of up to
        ROLLING_TRAINS earlier headways on the same platform, z-score and anomaly
        flag (|z| > 3). Headways are null for the first train after a silence.
    """
    platform = ["station_uri", "route_uri", "stop_uri"]
    in_order = W.partitionBy(*platform).orderBy("snapshot_ts")

    polls = (
        departures.groupBy(*platform, "snapshot_ts", "snapshot_dt")
        .agg(
            F.min(F.when(F.col("train_no") == 0, F.col("dep_ts"))).alias("first_ts"),
            F.min(F.when(F.col("train_no") == 1, F.col("dep_ts"))).alias("second_ts"),
        )
        .withColumn("prev_first", F.lag("first_ts").over(in_order))
        .withColumn("prev_second", F.lag("second_ts").over(in_order))
        .withColumn(
            "after_silence",
            F.coalesce(
                F.col("snapshot_ts") - F.lag("snapshot_ts").over(in_order)
                > MAX_POLL_GAP_SEC,
                F.lit(True),
            ),
        )
        .withColumn("run", F.sum(F.col("after_silence").cast("int")).over(in_order))
    )
    moved = F.col("first_ts") - F.col("prev_first")
    was_due = F.col("prev_first") - F.col("snapshot_ts") <= NEARLY_DUE_SEC
    has_left = was_due & F.when(
        F.col("prev_second").isNotNull(),
        F.abs(F.col("first_ts") - F.col("prev_second")) < F.abs(moved),
    ).otherwise(moved > 90)

    earlier = in_order.rowsBetween(-ROLLING_TRAINS, -1)
    enough = F.count("headway_mins").over(earlier) >= MIN_HISTORY
    return (
        polls.filter(~F.col("after_silence") & has_left)
        .withColumn("dep_ts", F.col("prev_first"))
        .withColumn(
            "headway_mins",
            F.round(
                (
                    F.col("dep_ts")
                    - F.lag("dep_ts").over(
                        W.partitionBy(*platform, "run").orderBy("snapshot_ts")
                    )
                )
                / 60.0,
                2,
            ),
        )
        .withColumn(
            "roll_mean", F.when(enough, F.avg("headway_mins").over(earlier))
        )
        .withColumn(
            "roll_std", F.when(enough, F.stddev("headway_mins").over(earlier))
        )
        .withColumn(
            "z",
            (F.col("headway_mins") - F.col("roll_mean"))
            / F.greatest(F.col("roll_std"), F.lit(ROUNDING_STD_MIN)),
        )
        .withColumn("anomaly", F.coalesce(F.abs(F.col("z")) > 3, F.lit(False)))
        .select(
            F.concat_ws(":", "stop_uri", "route_uri", "snapshot_ts").alias("_id"),
            *platform,
            "dep_ts",
            "headway_mins",
            "roll_mean",
            "roll_std",
            "z",
            "anomaly",
            "snapshot_ts",
            "snapshot_dt",
        )
    )


def start_raw_stream(raw_json, cfg):
    return (
        raw_json.writeStream.format("mongodb")
        .options(**mongo_options(cfg, cfg["RAW_COLL"]))
        .option("checkpointLocation", os.path.join(cfg["CHK_DIR"], "raw_direct"))
        .start()
    )


def start_departures_stream(departures_df, cfg):
    """
    Store each micro-batch of departures, then compute headway metrics from it and
    the recent history in MongoDB. One micro-batch alone is too short for rolling stats.
    """

    def process_batch(batch_df, batch_id: int):
        batch_df.persist()
        try:
            start = batch_df.agg(F.min("snapshot_ts")).first()[0]
            if start is None:
                return
            batch_df.write.format("mongodb").mode("append").options(
                **mongo_options(cfg, cfg["DER_COLL"])
            ).save()
            history = (
                batch_df.sparkSession.read.format("mongodb")
                .schema(batch_df.schema)
                .options(**mongo_options(cfg, cfg["DER_COLL"]))
                .load()
                .filter(F.col("snapshot_ts") >= start - LOOKBACK_SEC)
            )
            headway_metrics(history).filter(F.col("snapshot_ts") >= start).write.format(
                "mongodb"
            ).mode("append").options(**mongo_options(cfg, cfg["MET_COLL"])).save()
        finally:
            batch_df.unpersist()

    return (
        departures_df.writeStream.option(
            "checkpointLocation", os.path.join(cfg["CHK_DIR"], "departures")
        )
        .foreachBatch(process_batch)
        .start()
    )


def main():
    cfg = get_cfg()
    spark = build_spark()

    raw_df = read_kafka_stream(spark, cfg["BROKER"], cfg["TOPIC"])
    raw_json, departures = parse_stream(raw_df, schemas())

    start_raw_stream(raw_json, cfg)
    start_departures_stream(departures, cfg)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
