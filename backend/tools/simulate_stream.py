from __future__ import annotations

import argparse
import itertools
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_TRAIN_DIR = PROJECT_ROOT / "datasets" / "train"

KNOWN_BAD_TEMPLATES = [
    "ERROR [AuthService] Authentication failed for user admin from 10.0.4.21",
    "ERROR [DatabaseService] Database connection refused on host 10.0.12.45:5432",
    "CRITICAL [APIGateway] Potential SQL injection attempt detected in query param id=' OR 1=1--",
    "ERROR [AuthService] Login failed: invalid credentials for user root from 192.168.1.99",
    "ERROR [NetworkService] Database connection timeout after 5000 ms on primary node",
]


def load_source_lines(train_dir: Path) -> list[str]:
    lines: list[str] = []
    if not train_dir.exists():
        return lines
    for path in sorted(train_dir.rglob("*")):
        if path.is_file() and path.suffix.lower() in {".txt", ".log", ".csv", ".json"}:
            with path.open("r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    stripped = line.strip()
                    if stripped:
                        lines.append(stripped)
    return lines


def format_injected_bad_line() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return f"{ts} {random.choice(KNOWN_BAD_TEMPLATES)}"


def build_batch(
    line_iter,
    batch_size: int,
    anomaly_prob: float,
) -> list[str]:
    batch: list[str] = []
    for _ in range(batch_size):
        if random.random() < anomaly_prob:
            batch.append(format_injected_bad_line())
        else:
            batch.append(next(line_iter))
    return batch


def run_simulator(
    *,
    rate: float,
    url: str,
    file_path: Path | None,
    count: int,
    anomaly_prob: float,
    train_dir: Path,
) -> None:
    source_lines = load_source_lines(train_dir)
    if not source_lines:
        print(f"No source lines found in {train_dir}; using synthetic normal/bad lines only")
        source_lines = [
            "2026-01-01 12:00:00 INFO [APIGateway] GET /health 200 OK in 12 ms",
            "2026-01-01 12:00:01 INFO [CacheService] Cache hit for session key",
        ]

    line_iter = itertools.cycle(source_lines)
    interval = 0.1 if rate >= 10 else max(0.1, 1.0 / max(rate, 0.1))
    batch_size = max(1, min(1000, round(rate * interval)))
    sent = 0

    print(
        f"Streaming at ~{rate} lines/s (batch={batch_size} every {interval:.2f}s) -> "
        f"{file_path if file_path else url}"
    )

    client = None if file_path else httpx.Client(timeout=10.0)
    try:
        while count <= 0 or sent < count:
            t0 = time.monotonic()
            remaining = (count - sent) if count > 0 else batch_size
            current_batch_size = min(batch_size, remaining)
            batch = build_batch(line_iter, current_batch_size, anomaly_prob)

            if file_path is not None:
                file_path.parent.mkdir(parents=True, exist_ok=True)
                with file_path.open("a", encoding="utf-8") as f:
                    for line in batch:
                        f.write(line + "\n")
                    f.flush()
            else:
                assert client is not None
                resp = client.post(url, json={"lines": batch})
                resp.raise_for_status()

            sent += len(batch)
            if sent % max(batch_size * 10, 50) < batch_size:
                print(f"[simulate_stream] sent={sent} lines")

            elapsed = time.monotonic() - t0
            sleep_for = interval - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)
    except KeyboardInterrupt:
        print(f"\nStopped after sending {sent} lines.")
    finally:
        if client is not None:
            client.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Replay dataset logs in real time to /stream/ingest or a watched file."
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="Target streaming rate in lines per second (default: 10)",
    )
    parser.add_argument(
        "--url",
        default="http://localhost:8000/stream/ingest",
        help="Ingest endpoint URL (default: http://localhost:8000/stream/ingest)",
    )
    parser.add_argument(
        "--file",
        type=Path,
        default=None,
        help="Optional file path to append lines to instead of POSTing over HTTP",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Total lines to send before exiting (0 = stream continuously)",
    )
    parser.add_argument(
        "--anomaly-prob",
        type=float,
        default=0.08,
        help="Probability of injecting a known-bad anomaly line (default: 0.08)",
    )
    parser.add_argument(
        "--train-dir",
        type=Path,
        default=DEFAULT_TRAIN_DIR,
        help="Directory containing source training logs",
    )
    args = parser.parse_args(argv)
    run_simulator(
        rate=args.rate,
        url=args.url,
        file_path=args.file,
        count=args.count,
        anomaly_prob=args.anomaly_prob,
        train_dir=args.train_dir,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
