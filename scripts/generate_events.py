"""Generate synthetic card-transaction events as JSON lines, or publish them to Kafka.

Includes replayed events, malformed payloads, a burst on one account (velocity)
and a multi-country account so every rule has something to detect.

    python scripts/generate_events.py --out data/events --files 5
    python scripts/generate_events.py --kafka localhost:9092 --topic transactions   # needs kafka-python
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta
from pathlib import Path


def make_events(n: int = 200, seed: int = 11, start: datetime | None = None) -> list[str]:
    rnd = random.Random(seed)
    t0 = start or datetime(2026, 3, 1, 9, 0, 0)
    accounts = [f"A{i:04d}" for i in range(1, 21)]
    events: list[dict] = []
    for i in range(n):
        events.append({
            "event_id": f"E{i:06d}",
            "account_id": rnd.choice(accounts),
            "amount": round(rnd.uniform(5, 400), 2),
            "currency": "USD",
            "merchant_category": rnd.choice(["GROCERY", "FUEL", "DINING", "ONLINE_RETAIL"]),
            "country": "US",
            "event_time": (t0 + timedelta(seconds=i * 15)).isoformat(),
        })
    # velocity burst + high spend on one account within 2 minutes
    for j in range(6):
        events.append({"event_id": f"B{j:03d}", "account_id": "A9999", "amount": 1500.00, "currency": "USD",
                       "merchant_category": "ONLINE_RETAIL", "country": "US",
                       "event_time": (t0 + timedelta(minutes=10, seconds=j * 20)).isoformat()})
    # same account, two countries inside one window
    for j, c in enumerate(["US", "BR"]):
        events.append({"event_id": f"M{j:03d}", "account_id": "A8888", "amount": 50.0, "currency": "USD",
                       "merchant_category": "TRAVEL", "country": c,
                       "event_time": (t0 + timedelta(minutes=20, seconds=j * 30)).isoformat()})
    lines = [json.dumps(e) for e in events]
    lines += [lines[3], lines[4]]                        # replays
    lines += ['{"event_id": "BAD1", "amount": "oops"', "not json at all"]  # malformed
    return lines


def write_files(lines: list[str], out: Path, files: int) -> None:
    out.mkdir(parents=True, exist_ok=True)
    size = -(-len(lines) // files)
    for k in range(files):
        (out / f"events_{k:03d}.json").write_text("\n".join(lines[k * size:(k + 1) * size]) + "\n")


def publish(lines: list[str], bootstrap: str, topic: str) -> None:  # pragma: no cover
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=bootstrap)
    for line in lines:
        producer.send(topic, line.encode())
    producer.flush()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/events")
    ap.add_argument("--files", type=int, default=5)
    ap.add_argument("--kafka")
    ap.add_argument("--topic", default="transactions")
    a = ap.parse_args()
    ev = make_events()
    if a.kafka:
        publish(ev, a.kafka, a.topic)
    else:
        write_files(ev, Path(a.out), a.files)
    print(f"{len(ev)} events generated")
