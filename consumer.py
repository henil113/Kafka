"""
consumer.py
───────────
Consumes food hygiene rating messages from the Kafka topic and writes
one CSV file per local authority into the OUTPUT_DIR directory.

The consumer:
  - reads from all partitions of the topic
  - groups messages by LocalAuthorityName
  - flushes a CSV file for each authority when it is done

Usage
─────
    python consumer.py              # runs until interrupted (Ctrl-C)
    python consumer.py --timeout 30 # stop after 30 s of no new messages
"""

import argparse
import csv
import json
import os
import re
import sys
from collections import defaultdict

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

import config


# ─────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────

def safe_filename(name: str) -> str:
    """Convert an authority name to a safe file-system name."""
    name = name.strip()
    name = re.sub(r"[^\w\s-]", "", name)
    name = re.sub(r"\s+", "_", name)
    return name + ".csv"


def write_csv(authority_name: str, records: list[dict]) -> str:
    """Write a list of establishment dicts to a CSV file; return the path."""
    os.makedirs(config.OUTPUT_DIR, exist_ok=True)
    filename = safe_filename(authority_name)
    filepath = os.path.join(config.OUTPUT_DIR, filename)

    with open(filepath, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=config.CSV_COLUMNS,
            extrasaction="ignore",   # silently ignore extra keys
        )
        writer.writeheader()
        writer.writerows(records)

    return filepath


# ─────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────

def run(timeout_ms: int = 10_000) -> None:
    """
    Consume messages until the topic is drained or a timeout occurs.

    Parameters
    ----------
    timeout_ms:
        How long (ms) to wait for new messages before stopping.
    """
    print(f"[consumer] Connecting to {config.KAFKA_BOOTSTRAP_SERVERS} …")

    try:
        consumer = KafkaConsumer(
            config.TOPIC_NAME,
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset="earliest",         # read from the beginning
            enable_auto_commit=True,
            group_id="food-hygiene-csv-writer",
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            consumer_timeout_ms=timeout_ms,        # StopIteration when idle
        )
    except NoBrokersAvailable:
        print(
            "ERROR: cannot reach Kafka broker. "
            "Is the Docker stack running? (docker compose up -d)",
            file=sys.stderr,
        )
        sys.exit(1)

    print(f"[consumer] Listening on topic '{config.TOPIC_NAME}' …")
    print(f"           Will stop after {timeout_ms // 1000} s of silence.\n")

    # Buffer: authority_name → list of establishment dicts
    buffer: dict[str, list[dict]] = defaultdict(list)
    total_consumed = 0

    try:
        for msg in consumer:
            record = msg.value
            authority_name = record.get("LocalAuthorityName", "Unknown")
            buffer[authority_name].append(record)
            total_consumed += 1

            if total_consumed % 500 == 0:
                print(f"  … consumed {total_consumed} records so far")

    except KeyboardInterrupt:
        print("\n[consumer] Interrupted by user.")

    finally:
        consumer.close()

    # ── Write CSV files ──────────────────────────────────────────────
    print(f"\n[consumer] Total records consumed: {total_consumed}")
    print(f"[consumer] Writing CSV files to '{config.OUTPUT_DIR}/' …\n")

    for authority_name, records in sorted(buffer.items()):
        filepath = write_csv(authority_name, records)
        print(f"  ✔ {filepath}  ({len(records)} rows)")

    print(f"\n[consumer] Done. {len(buffer)} CSV file(s) written.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="FSA Food Hygiene Kafka Consumer – writes one CSV per authority."
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=10,
        metavar="SECONDS",
        help="Stop after this many seconds with no new messages (default: 10).",
    )
    args = parser.parse_args()
    run(timeout_ms=args.timeout * 1_000)


if __name__ == "__main__":
    main()
