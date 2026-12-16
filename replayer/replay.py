#!/usr/bin/env python3
"""Replay the stream split (~20%) of data/customer_care_emails.csv as live JSON
events into Apache NiFi ListenHTTP.

Note: This stream is a real-time replay of the same public Hugging Face dataset
(rtweera/customer_care_emails), ordered by timestamp so batch takes the first 80%
and stream replays the remaining 20% with event_time set to UTC now.
"""

import argparse
import csv
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import dateutil.parser
import requests


def parse_utc_timestamp(val: str) -> datetime:
    val_clean = val.strip()
    if val_clean.endswith("Z"):
        return datetime.fromisoformat(val_clean[:-1] + "+00:00").astimezone(timezone.utc)
    try:
        dt = datetime.fromisoformat(val_clean)
    except ValueError:
        dt = dateutil.parser.parse(val_clean)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def load_sorted_rows(csv_path: Path) -> list[dict]:
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    rows.sort(
        key=lambda r: (
            parse_utc_timestamp(r["timestamp"]),
            r["thread_id"],
            r["sender"],
            r["message_body"],
        )
    )
    return rows


def wait_for_nifi_listen(url: str, timeout_s: int = 120) -> None:
    """Poll NiFi ListenHTTP endpoint until it is reachable (GET returns non-connection-error)."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            requests.get(url, timeout=3)
            return
        except requests.RequestException:
            time.sleep(2)
    raise TimeoutError(f"NiFi ListenHTTP endpoint not reachable at {url} after {timeout_s}s")


def replay_events(
    csv_path: Path,
    url: str,
    rate_eps: float,
    max_events: int,
    stream_fraction: float,
    all_to_both: bool,
) -> None:
    rows = load_sorted_rows(csv_path)
    total = len(rows)

    if all_to_both:
        selected = rows
        mode_label = "DEMO_MODE / --all-to-both (full dataset)"
    else:
        split_idx = int(round(total * (1.0 - stream_fraction)))
        selected = rows[split_idx:]
        mode_label = f"STREAM_FRACTION={stream_fraction} (rows [{split_idx}:{total}])"

    if max_events > 0:
        selected = selected[:max_events]

    print(
        f"[replayer] Starting replay: {len(selected)} events -> {url} "
        f"at {rate_eps} events/s ({mode_label})",
        flush=True,
    )

    session = requests.Session()
    interval = (1.0 / rate_eps) if rate_eps > 0 else 0.0
    sent = 0
    failed = 0

    for idx, row in enumerate(selected, start=1):
        payload = dict(row)
        payload["event_time"] = datetime.now(timezone.utc).isoformat()

        start_t = time.monotonic()
        try:
            resp = session.post(url, json=payload, timeout=10)
            if resp.status_code in (200, 201, 202, 204):
                sent += 1
            else:
                failed += 1
                print(
                    f"[replayer] Event {idx} failed HTTP {resp.status_code}: {resp.text[:200]}",
                    file=sys.stderr,
                    flush=True,
                )
        except requests.RequestException as exc:
            failed += 1
            print(f"[replayer] Event {idx} request error: {exc}", file=sys.stderr, flush=True)

        if idx % 50 == 0 or idx == len(selected):
            print(f"[replayer] Progress: {idx}/{len(selected)} (sent={sent}, failed={failed})", flush=True)

        if interval > 0 and idx < len(selected):
            elapsed = time.monotonic() - start_t
            if elapsed < interval:
                time.sleep(interval - elapsed)

    print(f"[replayer] Finished: sent={sent}, failed={failed}", flush=True)
    if failed > 0:
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay customer care emails to NiFi ListenHTTP.")
    parser.add_argument("--csv-path", default=os.getenv("CSV_PATH", "/app/data/customer_care_emails.csv"))
    parser.add_argument("--url", default=os.getenv("NIFI_INGEST_URL", "http://nifi:8081/emails"))
    parser.add_argument("--rate", type=float, default=float(os.getenv("REPLAY_RATE_EPS", "5")))
    parser.add_argument("--max-events", type=int, default=int(os.getenv("REPLAY_MAX_EVENTS", "0")))
    parser.add_argument("--stream-fraction", type=float, default=float(os.getenv("STREAM_FRACTION", "0.2")))
    parser.add_argument(
        "--all-to-both",
        action="store_true",
        default=os.getenv("DEMO_MODE", "false").strip().lower() in ("1", "true", "yes"),
        help="Replay all 2,259 rows to test cross-pipeline idempotency.",
    )
    parser.add_argument(
        "--standby",
        action="store_true",
        help="Container entrypoint mode: replay only if REPLAY_ON_START=true, otherwise stay healthy in standby.",
    )
    args = parser.parse_args()

    if args.standby:
        replay_on_start = os.getenv("REPLAY_ON_START", "false").strip().lower() in ("1", "true", "yes")
        if replay_on_start:
            wait_for_nifi_listen(args.url, timeout_s=180)
            replay_events(
                csv_path=Path(args.csv_path),
                url=args.url,
                rate_eps=args.rate,
                max_events=args.max_events,
                stream_fraction=args.stream_fraction,
                all_to_both=args.all_to_both,
            )
        else:
            print("[replayer] Standby mode active (REPLAY_ON_START=false). Waiting for manual/demo exec.", flush=True)
        while True:
            time.sleep(60)
    else:
        replay_events(
            csv_path=Path(args.csv_path),
            url=args.url,
            rate_eps=args.rate,
            max_events=args.max_events,
            stream_fraction=args.stream_fraction,
            all_to_both=args.all_to_both,
        )


if __name__ == "__main__":
    main()
