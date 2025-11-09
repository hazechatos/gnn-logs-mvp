#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Replay logs into Kafka as JSON:
{ ts, service, host, pod, message, attrs }

- Reads .log/.txt/.jsonl (optionally .gz) from --data-dir (default: /data)
- Infers 'service' from filename/parent dir if not present
- Extracts/normalizes timestamps when possible; otherwise generates them
- Adjustable replay speed (e.g., 1x, 5x, 10x) or fixed QPS throttle
- Falls back to stdout if Kafka client is unavailable

Examples:
  python replay.py --topic logs.raw --bootstrap kafka:9092 --speed 5x
  python replay.py --topic logs.raw --qps 500 --no-sleep
"""

import argparse
import gzip
import io
import json
import os
import random
import re
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, Generator, Iterable, Optional, Tuple

# Optional deps: we'll try both, then fallback to stdout
KAFKA_MODE = "stdout"
KafkaProducer = None  # type: ignore

try:
    # Fast, C-backed client
    from confluent_kafka import Producer as ConfluentProducer  # type: ignore
    KAFKA_MODE = "confluent"
except Exception:
    try:
        from kafka import KafkaProducer as KafkaPyProducer  # type: ignore
        KAFKA_MODE = "kafka-python"
    except Exception:
        KAFKA_MODE = "stdout"

# Optional robust timestamp parsing
try:
    from dateutil import parser as du_parser  # type: ignore
except Exception:
    du_parser = None  # type: ignore

# -------- Timestamp parsing heuristics --------

# Common timestamp regexes (captures rough ISO, syslog, and typical formats)
TS_CANDIDATES = [
    r"(?P<ts>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?)",  # 2025-10-20 12:34:56(.123)Z
    r"(?P<ts>\w{3}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2})",                  # Nov 24 19:53:12
    r"(?P<ts>\d{2}/\d{2}/\d{4}[ T]\d{2}:\d{2}:\d{2}(?:,\d{3})?)",    # 10/26/2009 07:41:39,654
]

TS_PATTERNS = [re.compile(p) for p in TS_CANDIDATES]

def parse_ts(line: str) -> Optional[datetime]:
    """Try hard to extract a timestamp from a log line."""
    # First, try regex patterns to extract timestamp strings (more precise, avoids false matches)
    for pat in TS_PATTERNS:
        m = pat.search(line)
        if not m:
            continue
        ts_raw = m.group("ts")
        try:
            if du_parser:
                # Use dateutil on extracted timestamp only (avoids parsing log levels as timezones)
                dt = du_parser.parse(ts_raw, default=datetime.now(timezone.utc))
            else:
                # Very rough parsing without dateutil (best-effort)
                if "-" in ts_raw and ":" in ts_raw:
                    # ISO-ish
                    ts_raw = ts_raw.replace("Z", "+00:00")
                    dt = datetime.fromisoformat(ts_raw)  # may raise
                elif ts_raw.count(":") == 2 and " " in ts_raw[:6]:
                    # "Nov 24 19:53:12" -> assume current year, UTC
                    dt = datetime.strptime(
                        f"{datetime.utcnow().year} {ts_raw}", "%Y %b %d %H:%M:%S"
                    ).replace(tzinfo=timezone.utc)
                elif "/" in ts_raw and ts_raw.count(":") == 2:
                    # "10/26/2009 07:41:39,654"
                    ts_raw2 = ts_raw.replace(",", ".")
                    dt = datetime.strptime(ts_raw2, "%m/%d/%Y %H:%M:%S.%f").replace(tzinfo=timezone.utc)
                else:
                    raise ValueError
            # Heuristic: reject absurdly old timestamps (before 2000)
            if dt.year < 2000:
                continue
            # Ensure timezone-aware in UTC
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            return dt
        except Exception:
            continue
    
    # Fallback: try dateutil fuzzy parsing on entire line (only if regex failed)
    # This can produce warnings but is a last resort
    if du_parser:
        try:
            import warnings
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")  # Suppress timezone warnings from fuzzy parsing
                dt = du_parser.parse(line, fuzzy=True, default=datetime.now(timezone.utc))
            # Heuristic: reject absurdly old timestamps (before 2000)
            if dt.year < 2000:
                return None
            # Ensure timezone-aware in UTC
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            return dt
        except Exception:
            pass
    
    return None

# -------- Service inference --------

def infer_service(file_path: Path, line: str) -> str:
    """
    Try to infer a 'service' label from file name, parent directory, or content hints.
    """
    # 1) Parent directory
    parent = file_path.parent.name.lower()
    if parent and parent not in (".", "data"):
        if re.match(r"[a-z0-9._-]{2,32}$", parent):
            return parent

    # 2) File stem
    stem = file_path.stem.lower()
    if stem and re.match(r"[a-z0-9._-]{2,32}$", stem):
        return stem

    # 3) Content hints
    if "payment" in line.lower():
        return "payments"
    if "auth" in line.lower() or "login" in line.lower():
        return "identity"
    if "cart" in line.lower() or "checkout" in line.lower():
        return "checkout"

    return "unknown"

# -------- File reading --------

TEXT_EXT = {".log", ".txt", ".jsonl", ".json", ".csv"}
GZ_EXT = {".gz"}

def open_any(path: Path):
    if path.suffix in GZ_EXT:
        return io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8", errors="ignore")
    return open(path, "r", encoding="utf-8", errors="ignore")

def discover_files(data_dir: Path) -> Iterable[Path]:
    if not data_dir.exists():
        return []
    for p in sorted(data_dir.rglob("*")):
        if p.is_file():
            if p.suffix in TEXT_EXT or p.suffix in GZ_EXT:
                yield p

def iter_lines(path: Path) -> Generator[str, None, None]:
    with open_any(path) as f:
        for line in f:
            line = line.strip("\r\n")
            if line:
                yield line

# -------- Record shaping --------

def shape_record(
    line: str,
    file_path: Path,
    default_ts: datetime,
) -> Dict:
    """
    Make a JSON-friendly record: {ts, service, host, pod, message, attrs}
    """
    dt = parse_ts(line) or default_ts
    service = infer_service(file_path, line)
    # Basic attrs; feel free to enrich later
    record = {
        "ts": dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "service": service,
        "host": None,
        "pod": None,
        "message": line,
        "attrs": {
            "source_file": str(file_path),
        },
    }
    return record

# -------- Kafka helpers --------

def build_kafka_producer(bootstrap: str):
    global KAFKA_MODE, KafkaProducer
    if KAFKA_MODE == "confluent":
        conf = {
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "batch.num.messages": 10000,
            "compression.type": "zstd",
        }
        return ConfluentProducer(conf)
    elif KAFKA_MODE == "kafka-python":
        return KafkaPyProducer(
            bootstrap_servers=bootstrap,
            acks=1,
            linger_ms=50,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda v: v.encode("utf-8") if v else None,
            compression_type="gzip",
        )
    else:
        return None

def kafka_send(producer, topic: str, value: Dict, key: Optional[str] = None):
    if producer is None:
        # stdout fallback
        sys.stdout.write(json.dumps({"topic": topic, "key": key, "value": value}) + "\n")
        return

    if KAFKA_MODE == "confluent":
        def _cb(err, msg):
            if err is not None:
                sys.stderr.write(f"[WARN] delivery failed: {err}\n")
        producer.produce(topic=topic, key=key, value=json.dumps(value), callback=_cb)
    else:
        # kafka-python
        producer.send(topic, key=key, value=value)

def kafka_flush(producer):
    if producer is None:
        return
    if KAFKA_MODE == "confluent":
        producer.flush(10)
    else:
        producer.flush(10)

# -------- Replay pacing --------

def parse_speed(speed: Optional[str]) -> float:
    """
    Return acceleration factor (e.g., 5x -> 5.0). Default 1.0 if not set/invalid.
    """
    if not speed:
        return 1.0
    m = re.match(r"^\s*(\d+(?:\.\d+)?)\s*x\s*$", speed.lower())
    if not m:
        return 1.0
    return float(m.group(1))

def sleep_for(delta: float):
    if delta <= 0:
        return
    try:
        time.sleep(delta)
    except Exception:
        pass

# -------- Main --------

def main():
    ap = argparse.ArgumentParser(description="Replay logs into Kafka as JSON.")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"), help="Kafka bootstrap servers")
    ap.add_argument("--topic", default=os.getenv("TOPIC", "logs.raw"), help="Kafka topic")
    ap.add_argument("--data-dir", default=os.getenv("DATA_DIR", "/data"), help="Directory with input logs")
    ap.add_argument("--speed", default=os.getenv("REPLAY_SPEED", "5x"), help="Acceleration factor like 1x, 5x, 10x")
    ap.add_argument("--qps", type=float, default=0.0, help="If >0, send at fixed queries-per-second (ignores message timestamps)")
    ap.add_argument("--partition-key", default="service", choices=["service", "file", "none"], help="Kafka key to use")
    ap.add_argument("--no-sleep", action="store_true", help="Do not sleep between messages (best throughput)")
    ap.add_argument("--shuffle-files", action="store_true", help="Replay files in random order")
    ap.add_argument("--max-lines", type=int, default=0, help="Stop after N lines (0 = no limit)")
    args = ap.parse_args()

    data_dir = Path(args.data_dir)
    files = list(discover_files(data_dir))
    if not files:
        sys.stderr.write(f"[ERROR] No input files found under {data_dir}\n")
        sys.exit(1)

    if args.shuffle_files:
        random.shuffle(files)

    accel = parse_speed(args.speed)
    use_fixed_qps = args.qps and args.qps > 0
    period = 1.0 / args.qps if use_fixed_qps else 0.0

    producer = build_kafka_producer(args.bootstrap)
    sys.stderr.write(f"[INFO] Mode={KAFKA_MODE}, topic={args.topic}, files={len(files)}, speed={accel}x, qps={args.qps}\n")

    sent = 0
    t0 = time.time()
    last_send = t0

    prev_ts: Optional[datetime] = None

    try:
        for fp in files:
            default_ts = datetime.now(timezone.utc)
            for line in iter_lines(fp):
                rec = shape_record(line, fp, default_ts)
                # Kafka key
                if args.partition_key == "service":
                    key = rec["service"]
                elif args.partition_key == "file":
                    key = Path(rec["attrs"]["source_file"]).name
                else:
                    key = None

                # pacing
                if not args.no_sleep:
                    if use_fixed_qps:
                        now = time.time()
                        next_due = last_send + period
                        if now < next_due:
                            sleep_for(next_due - now)
                        last_send = time.time()
                    else:
                        # Use deltas between record timestamps when available
                        current_ts = None
                        try:
                            current_ts = datetime.fromisoformat(rec["ts"].replace("Z", "+00:00"))
                        except Exception:
                            pass
                        if prev_ts and current_ts:
                            dt = (current_ts - prev_ts).total_seconds()
                            if dt > 0:
                                sleep_for(dt / max(1.0, accel))
                        prev_ts = current_ts or prev_ts

                kafka_send(producer, args.topic, rec, key=key)
                sent += 1
                if sent % 2000 == 0:
                    # flush periodically
                    kafka_flush(producer)
                    elapsed = time.time() - t0
                    rate = sent / max(0.001, elapsed)
                    sys.stderr.write(f"[INFO] sent={sent} lines in {elapsed:.1f}s ({rate:.1f} LPS)\n")

                if args.max_lines and sent >= args.max_lines:
                    raise KeyboardInterrupt

        kafka_flush(producer)
    except KeyboardInterrupt:
        sys.stderr.write("[INFO] Interrupted. Flushing…\n")
        kafka_flush(producer)
    except Exception as e:
        sys.stderr.write(f"[ERROR] {e}\n")
        kafka_flush(producer)

    elapsed = time.time() - t0
    rate = sent / max(0.001, elapsed)
    sys.stderr.write(f"[INFO] Done. sent={sent} lines in {elapsed:.1f}s ({rate:.1f} LPS)\n")


if __name__ == "__main__":
    main()
