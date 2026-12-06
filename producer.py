"""Synthetic IoT sensor-event producer.

Two modes:
  file  (default) — writes JSON-lines batch files into data/events/, which the
                    streaming jobs consume as a file source. No broker needed.
  kafka           — publishes to a Kafka topic (requires kafka-python and a
                    reachable broker, e.g. localhost:9092).

Events: event_id, device_id, device_type, event_time, temperature,
vibration, pressure. ~2% of events are anomalous (temperature/vibration
spikes) so downstream alerting/aggregation has something interesting to find.
"""
from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEVICE_TYPES = ["pump", "motor", "conveyor"]
BASELINES = {  # device_type -> (temp C, vibration mm/s, pressure kPa)
    "pump": (65.0, 3.2, 420.0),
    "motor": (72.0, 4.1, 380.0),
    "conveyor": (45.0, 2.4, 300.0),
}


def make_event(rng: random.Random, ts: datetime, seq: int) -> dict:
    device_type = rng.choice(DEVICE_TYPES)
    temp, vib, pres = BASELINES[device_type]
    event = {
        "event_id": f"evt-{seq:06d}",
        "device_id": f"{device_type}-{rng.randint(1, 8):02d}",
        "device_type": device_type,
        "event_time": ts.isoformat(),
        "temperature": round(rng.gauss(temp, 3.0), 2),
        "vibration": round(max(0.1, rng.gauss(vib, 0.7)), 2),
        "pressure": round(rng.gauss(pres, 15.0), 2),
    }
    if rng.random() < 0.02:  # anomaly spike
        event["temperature"] = round(event["temperature"] + rng.uniform(25, 45), 2)
        event["vibration"] = round(event["vibration"] + rng.uniform(4, 8), 2)
    return event


def produce_file(out_dir: str, batches: int, per_batch: int, seed: int = 7,
                 flush_events: int = 0) -> int:
    rng = random.Random(seed)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    seq = 0
    for b in range(batches):
        path = out / f"events-{b:03d}.json"
        with path.open("w") as fh:
            for _ in range(per_batch):
                # Batches advance through time like a real stream: batch b
                # covers ~100s starting at b*110s, so event time moves forward
                # between files (with a small overlap for late arrivals).
                ts = start + timedelta(seconds=b * 110 + rng.randint(0, 100))
                fh.write(json.dumps(make_event(rng, ts, seq)) + "\n")
                seq += 1
        print(f"producer: wrote {per_batch} events -> {path}")
    if flush_events:
        # A small, later "heartbeat" batch. In append mode a streaming sink
        # only emits a window once the watermark passes its end, so a real
        # stream's next batch is what closes the previous windows — this
        # batch plays that role for the demo.
        path = out / "events-flush.json"
        flush_start = start + timedelta(seconds=batches * 110 + 180)
        with path.open("w") as fh:
            for i in range(flush_events):
                ts = flush_start + timedelta(seconds=rng.randint(0, 30))
                fh.write(json.dumps(make_event(rng, ts, seq + i)) + "\n")
        seq += flush_events
        print(f"producer: wrote {flush_events} flush events -> {path}")
    return seq


def produce_kafka(topic: str, bootstrap: str, count: int, seed: int = 7) -> int:
    from kafka import KafkaProducer  # imported lazily; only needed in kafka mode

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    rng = random.Random(seed)
    start = datetime.now(timezone.utc)
    for seq in range(count):
        ts = start + timedelta(seconds=seq)
        producer.send(topic, make_event(rng, ts, seq))
        time.sleep(0.01)
    producer.flush()
    print(f"producer: sent {count} events to kafka topic '{topic}'")
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--out-dir", default="data/events")
    parser.add_argument("--batches", type=int, default=5)
    parser.add_argument("--per-batch", type=int, default=200)
    parser.add_argument("--flush-events", type=int, default=0,
                        help="extra later batch that closes open windows (watermark demos)")
    parser.add_argument("--topic", default="iot-sensors")
    parser.add_argument("--bootstrap", default="localhost:9092")
    args = parser.parse_args()
    if args.mode == "kafka":
        produce_kafka(args.topic, args.bootstrap, args.batches * args.per_batch)
    else:
        produce_file(args.out_dir, args.batches, args.per_batch,
                     flush_events=args.flush_events)


if __name__ == "__main__":
    main()
