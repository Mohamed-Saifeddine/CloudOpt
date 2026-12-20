#!/usr/bin/env python3
"""Phase 6, step 2: replay the trace slice into Kafka, at a chosen speed.

    docker compose exec notebook python src/pipelines/06b_replay_to_kafka.py --speed 30 --minutes 240

Reads   data/stream/replay/ (written by 06a_prepare_replay.py)
Sends   one JSON message per measure to the topic ``cloudopt.machine-usage``, keyed by
        machine_id: the measures of a machine stay in order in one partition.

The trace is replayed in event-time order, 10 trace-seconds at a time: with
``--speed 30``, 30 trace-seconds are sent per wall-clock second (one trace hour in two
minutes). ``--start-minute`` skips the beginning of the day, ``--minutes`` bounds the
replay. No Spark here: only pyarrow and confluent-kafka.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

TOPIC = "cloudopt.machine-usage"
STEP_SECONDS = 10


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--input", type=Path, default=PROJECT_ROOT / "data/stream/replay")
    parser.add_argument("--speed", type=float, default=30.0, help="trace seconds per wall second (default: %(default)s)")
    parser.add_argument("--start-minute", type=int, default=0, help="minute of the trace day to start at")
    parser.add_argument("--minutes", type=int, default=None, help="trace minutes to replay (default: all)")
    return parser.parse_args()


def ticks(table, start_s: int, end_s: int | None):
    """(tick start, rows) for each 10-second step of trace time, in order."""
    table = table.sort_by("event_time_s")
    times = table.column("event_time_s").to_numpy()
    first = max(int(times[0]), start_s)
    last = int(times[-1]) if end_s is None else min(end_s, int(times[-1]))
    tick = first - first % STEP_SECONDS
    while tick <= last:
        lo, hi = np.searchsorted(times, [tick, tick + STEP_SECONDS], side="left")
        yield tick, table.slice(lo, hi - lo).to_pylist()
        tick += STEP_SECONDS


def main() -> None:
    args = parse_args()
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    summary = json.loads((args.input.parent / "replay.json").read_text())
    table = pq.read_table(args.input)
    day_start = summary["day_starts_at_s"]
    start_s = day_start + args.start_minute * 60
    end_s = None if args.minutes is None else start_s + args.minutes * 60 - 1

    admin = AdminClient({"bootstrap.servers": args.bootstrap})
    if args.topic not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(args.topic, num_partitions=3, replication_factor=1)])[args.topic].result()
        print(f"[06b] created topic {args.topic}", flush=True)

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "linger.ms": 50,
        "compression.type": "lz4",
        "enable.idempotence": True,
    })
    print(f"[06b] replaying {summary['machine_count']} machines of trace day {summary['trace_day']} "
          f"from second {start_s} at x{args.speed:g} -> {args.topic}", flush=True)
    sent, started, last_report = 0, time.monotonic(), time.monotonic()
    for tick, rows in ticks(table, start_s, end_s):
        due = started + (tick - start_s) / args.speed
        delay = due - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        for row in rows:
            producer.produce(args.topic, key=row["machine_id"], value=json.dumps(row))
            sent += 1
        producer.poll(0)
        if time.monotonic() - last_report >= 10:
            last_report = time.monotonic()
            print(f"[06b] trace minute {(tick - day_start) // 60:>5}  sent {sent:,}", flush=True)
    producer.flush(30)
    elapsed = time.monotonic() - started
    print(f"[06b] done: {sent:,} messages in {elapsed:.0f} s ({sent / max(elapsed, 1e-9):,.0f} msg/s)", flush=True)


if __name__ == "__main__":
    main()
