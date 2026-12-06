# Streaming IoT Pipeline — Kafka-style Events + Structured Streaming

A real-time data-engineering demo: a producer emits synthetic IoT sensor
events (pumps, motors, conveyors), and a streaming job computes 1-minute
windowed aggregations per device type, flags anomalous readings, and writes
to a Parquet sink with checkpointing. All data is synthetic.

## What it demonstrates

- Event production with a realistic schema and planted anomalies (~2% spikes)
- Stream processing semantics: event-time windows, watermarking for late
  data (Spark engine), micro-batch checkpointing (both engines — a second
  run processes nothing new)
- Two interchangeable engines with identical aggregation logic:
  - **Spark engine** (`streaming_spark.py`) — Spark Structured Streaming over
    a file source, switchable to a real Kafka source (`--source kafka`)
  - **Local engine** (`streaming_local.py`) — pandas micro-batches with a
    file-based checkpoint, no JVM/broker required
- Kafka publishing path (`producer.py --mode kafka`, needs kafka-python + a broker)

## Tech stack

Python · Spark Structured Streaming · Kafka (optional) · pandas · Parquet/pyarrow

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>synthetic sensor events] -->|file mode| F[(data/events<br/>JSON-lines batches)]
    P -->|kafka mode| K[[Kafka topic<br/>iot-sensors]]
    F --> S[Streaming job<br/>watermark + 1-min windows<br/>anomaly flags]
    K --> S
    S -->|checkpointed append| SINK[(data/sink<br/>Parquet aggregates)]
```

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# Spark engine only: a Java 11/17 runtime must also be installed.
```

## Run the demo

```bash
python demo.py              # auto: Spark if available, else local engine
python demo.py --engine local
python demo.py --engine spark
```

With a local Kafka broker running, the full Kafka path is:

```bash
python producer.py --mode kafka --batches 5 --per-batch 200
python streaming_spark.py --source kafka
```

## A note on streaming semantics (visible in the demo)

The producer emits 5 data batches plus a small, later "flush" batch. In
append mode, the Spark sink only emits a window once the **watermark** passes
its end — so the flush batch is what closes the earlier windows, and the
flush batch's own windows appear when the *next* batch arrives. The local
engine instead aggregates everything it has read. Both engines therefore
agree on the 1,000 primary events and the 15 anomalies; their final window
counts differ by exactly the still-open flush windows. This is real
Structured Streaming behaviour, not a bug.

## Project structure

```
producer.py         synthetic IoT event producer (file or Kafka mode)
streaming_spark.py  Spark Structured Streaming job (file or Kafka source)
streaming_local.py  pandas micro-batch engine with checkpointing
demo.py             end-to-end runner with engine selection
```

## Skills demonstrated

Stream processing · event-time windows & watermarks · checkpointing /
exactly-once file sinks · Kafka integration · anomaly flagging on streaming
data · Parquet sinks · engine portability (Spark ↔ pandas micro-batch)
