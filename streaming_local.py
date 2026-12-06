"""Streaming job — local micro-batch engine (pandas).

Processes the producer's JSON-lines files in micro-batches, exactly like a
Structured Streaming file source: each run picks up only files it has not
seen before (tracked in a checkpoint file), computes 1-minute windowed
aggregations per device type, flags anomalous readings, and appends the
results to a Parquet sink. Safe to run repeatedly — already-processed files
are skipped.
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

ANOMALY_TEMP = 100.0
ANOMALY_VIBRATION = 9.0


def window_aggregate(df: pd.DataFrame) -> pd.DataFrame:
    """1-minute tumbling-window aggregates per device type."""
    df = df.copy()
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df["window_start"] = df["event_time"].dt.floor("min")
    df["is_anomaly"] = (df["temperature"] > ANOMALY_TEMP) | (df["vibration"] > ANOMALY_VIBRATION)
    return (
        df.groupby(["window_start", "device_type"], as_index=False)
        .agg(
            events=("event_id", "count"),
            avg_temperature=("temperature", "mean"),
            max_vibration=("vibration", "max"),
            avg_pressure=("pressure", "mean"),
            anomalies=("is_anomaly", "sum"),
        )
        .round(2)
    )


def _consolidate(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """Merge partial per-batch aggregates into final window aggregates.

    Averages are recombined weighted by event count; max/sum/count combine
    directly — the same algebra a streaming engine applies when it merges
    partial window state.
    """
    df = pd.concat(frames, ignore_index=True)
    df["_temp_sum"] = df["avg_temperature"] * df["events"]
    df["_pres_sum"] = df["avg_pressure"] * df["events"]
    out = (
        df.groupby(["window_start", "device_type"], as_index=False)
        .agg(
            events=("events", "sum"),
            _temp_sum=("_temp_sum", "sum"),
            _pres_sum=("_pres_sum", "sum"),
            max_vibration=("max_vibration", "max"),
            anomalies=("anomalies", "sum"),
        )
    )
    out["avg_temperature"] = (out["_temp_sum"] / out["events"]).round(2)
    out["avg_pressure"] = (out["_pres_sum"] / out["events"]).round(2)
    out = out.drop(columns=["_temp_sum", "_pres_sum"])
    out = out[["window_start", "device_type", "events", "avg_temperature",
               "max_vibration", "avg_pressure", "anomalies"]]
    return out.sort_values(["window_start", "device_type"]).reset_index(drop=True)


def run(events_dir: str, sink_dir: str, checkpoint: str) -> pd.DataFrame:
    """Process all unprocessed event files; return the consolidated sink."""
    sink = Path(sink_dir)
    sink.mkdir(parents=True, exist_ok=True)
    ckpt = Path(checkpoint)
    processed: set[str] = set(ckpt.read_text().split()) if ckpt.exists() else set()

    new_files = sorted(p for p in Path(events_dir).glob("*.json") if p.name not in processed)
    if not new_files:
        print("streaming(local): no new files to process")
    for path in new_files:
        raw = pd.read_json(path, lines=True)
        agg = window_aggregate(raw)
        out = sink / f"agg-{path.stem}.parquet"
        agg.to_parquet(out, index=False)
        processed.add(path.name)
        print(f"streaming(local): {path.name} -> {out.name} ({len(agg)} window rows)")

    ckpt.parent.mkdir(parents=True, exist_ok=True)
    ckpt.write_text("\n".join(sorted(processed)))
    partials = sorted(sink.glob("agg-*.parquet"))
    if not partials:
        return pd.DataFrame()
    consolidated = _consolidate([pd.read_parquet(p) for p in partials])
    consolidated.to_parquet(sink / "consolidated.parquet", index=False)
    return consolidated
