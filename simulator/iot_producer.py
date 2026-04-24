#!/usr/bin/env python3
"""
IoT Sensor Simulator — sends realistic sensor data to Amazon Kinesis

Simulates industrial sensors reporting temperature, humidity, and pressure.
Supports configurable anomaly injection for testing alert pipelines.

Usage:
    python iot_producer.py --sensors 10 --duration 60
    python iot_producer.py --sensors 5 --anomaly-rate 0.3 --duration 30
    python iot_producer.py --sensors 100 --duration 120 --stream-name my-stream

DVA-C02 Portfolio Project 03
"""

import argparse
import json
import logging
import random
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError

# ──────────────────────────────────────────────
# Logging
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
DEFAULT_STREAM_NAME = "iot-sensor-stream-dev"
DEFAULT_NUM_SENSORS = 10
DEFAULT_SEND_INTERVAL = 1.0   # seconds
DEFAULT_DURATION = 0           # 0 = run forever
DEFAULT_ANOMALY_RATE = 0.05    # 5% of readings are anomalous
MAX_BATCH_SIZE = 500           # Kinesis PutRecords limit

# Sensor normal ranges
NORMAL_RANGES = {
    "temperature": {"mean": 45.0, "std": 5.0, "min": 15.0, "max": 75.0},
    "humidity":    {"mean": 55.0, "std": 10.0, "min": 20.0, "max": 80.0},
    "pressure":    {"mean": 1013.0, "std": 20.0, "min": 950.0, "max": 1060.0},
}

# Anomaly ranges (out-of-spec values)
ANOMALY_RANGES = {
    "temperature": {"mean": 95.0, "std": 8.0},
    "humidity":    {"mean": 92.0, "std": 5.0},
    "pressure":    {"mean": 1095.0, "std": 15.0},
}

ANOMALY_TYPES = ["HIGH_TEMPERATURE", "HIGH_HUMIDITY", "HIGH_PRESSURE", "MULTIPLE_FAULT"]

# ──────────────────────────────────────────────
# Signal handling for graceful shutdown
# ──────────────────────────────────────────────
_running = True


def handle_signal(signum, frame):
    global _running
    logger.info("Shutdown signal received — stopping after current batch")
    _running = False


signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)


# ──────────────────────────────────────────────
# Sensor data generation
# ──────────────────────────────────────────────
def clamp(value: float, min_val: float, max_val: float) -> float:
    return max(min_val, min(max_val, value))


def generate_normal_reading(sensor_id: str) -> dict[str, Any]:
    """Generate a normal sensor reading within expected ranges."""
    return {
        "deviceId": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "temperature": round(
            clamp(
                random.gauss(NORMAL_RANGES["temperature"]["mean"], NORMAL_RANGES["temperature"]["std"]),
                NORMAL_RANGES["temperature"]["min"],
                NORMAL_RANGES["temperature"]["max"],
            ), 2
        ),
        "humidity": round(
            clamp(
                random.gauss(NORMAL_RANGES["humidity"]["mean"], NORMAL_RANGES["humidity"]["std"]),
                NORMAL_RANGES["humidity"]["min"],
                NORMAL_RANGES["humidity"]["max"],
            ), 2
        ),
        "pressure": round(
            clamp(
                random.gauss(NORMAL_RANGES["pressure"]["mean"], NORMAL_RANGES["pressure"]["std"]),
                NORMAL_RANGES["pressure"]["min"],
                NORMAL_RANGES["pressure"]["max"],
            ), 2
        ),
        "batteryLevel": round(random.uniform(60.0, 100.0), 1),
        "signalStrength": random.randint(-90, -40),  # dBm
        "status": "NORMAL",
        "anomalyType": None,
    }


def generate_anomaly_reading(sensor_id: str, anomaly_rate: float) -> dict[str, Any]:
    """
    Generate an anomaly reading with one or more out-of-spec measurements.
    The anomaly type is chosen randomly from ANOMALY_TYPES.
    """
    reading = generate_normal_reading(sensor_id)
    anomaly_type = random.choice(ANOMALY_TYPES)

    if anomaly_type in ("HIGH_TEMPERATURE", "MULTIPLE_FAULT"):
        reading["temperature"] = round(
            random.gauss(ANOMALY_RANGES["temperature"]["mean"], ANOMALY_RANGES["temperature"]["std"]), 2
        )
    if anomaly_type in ("HIGH_HUMIDITY", "MULTIPLE_FAULT"):
        reading["humidity"] = round(
            random.gauss(ANOMALY_RANGES["humidity"]["mean"], ANOMALY_RANGES["humidity"]["std"]), 2
        )
    if anomaly_type in ("HIGH_PRESSURE", "MULTIPLE_FAULT"):
        reading["pressure"] = round(
            random.gauss(ANOMALY_RANGES["pressure"]["mean"], ANOMALY_RANGES["pressure"]["std"]), 2
        )

    reading["status"] = "ANOMALY"
    reading["anomalyType"] = anomaly_type
    return reading


def generate_sensor_data(sensor_id: str, anomaly_rate: float) -> dict[str, Any]:
    """Generate sensor data — anomaly or normal based on configured rate."""
    if random.random() < anomaly_rate:
        return generate_anomaly_reading(sensor_id, anomaly_rate)
    return generate_normal_reading(sensor_id)


# ──────────────────────────────────────────────
# Kinesis helpers
# ──────────────────────────────────────────────
def send_to_kinesis_with_retry(
    kinesis_client,
    stream_name: str,
    records: list[dict],
    max_retries: int = 3,
) -> tuple[int, int]:
    """
    Send records to Kinesis using PutRecords (batch API).
    Implements exponential backoff for ProvisionedThroughputExceededException.

    Returns: (success_count, failed_count)
    """
    pending_records = records.copy()
    total_success = 0
    attempt = 0

    while pending_records and attempt < max_retries:
        attempt += 1
        kinesis_records = [
            {
                "Data": json.dumps(record).encode("utf-8"),
                "PartitionKey": record["deviceId"],  # Route by device for ordered reads
            }
            for record in pending_records
        ]

        try:
            response = kinesis_client.put_records(
                Records=kinesis_records,
                StreamName=stream_name,
            )
        except ClientError as e:
            error_code = e.response["Error"]["Code"]
            if error_code == "ProvisionedThroughputExceededException":
                wait = 2 ** attempt
                logger.warning("Throughput exceeded — backing off %ds (attempt %d/%d)", wait, attempt, max_retries)
                time.sleep(wait)
                continue
            logger.exception("Kinesis PutRecords failed with %s", error_code)
            return total_success, len(pending_records)

        failed_count = response["FailedRecordCount"]
        success_count = len(pending_records) - failed_count
        total_success += success_count

        if failed_count == 0:
            break

        # Retry only the failed records
        failed_records = []
        for i, result in enumerate(response["Records"]):
            if "ErrorCode" in result:
                failed_records.append(pending_records[i])
                if result["ErrorCode"] != "ProvisionedThroughputExceededException":
                    logger.warning(
                        "Record failed with non-retryable error: %s — %s",
                        result["ErrorCode"],
                        result.get("ErrorMessage", ""),
                    )

        pending_records = failed_records
        if pending_records:
            wait = min(2 ** attempt, 32)
            logger.warning(
                "Retrying %d failed records in %ds (attempt %d/%d)",
                len(pending_records), wait, attempt, max_retries,
            )
            time.sleep(wait)

    return total_success, len(pending_records)


# ──────────────────────────────────────────────
# Main simulator loop
# ──────────────────────────────────────────────
def run_simulator(
    stream_name: str,
    num_sensors: int,
    send_interval: float,
    duration: float,
    anomaly_rate: float,
    region: str,
) -> None:
    """
    Main simulator loop — generates and sends sensor data to Kinesis.

    Args:
        stream_name:   Kinesis stream name
        num_sensors:   Number of virtual sensors to simulate
        send_interval: Seconds between batches
        duration:      Total run time in seconds (0 = infinite)
        anomaly_rate:  Fraction of readings that are anomalous (0.0 – 1.0)
        region:        AWS region
    """
    kinesis = boto3.client("kinesis", region_name=region)
    sensor_ids = [f"sensor-{i:04d}" for i in range(num_sensors)]

    logger.info("=== IoT Sensor Simulator Started ===")
    logger.info("Stream:       %s", stream_name)
    logger.info("Sensors:      %d", num_sensors)
    logger.info("Interval:     %.1fs", send_interval)
    logger.info("Duration:     %s", f"{duration}s" if duration > 0 else "infinite")
    logger.info("Anomaly rate: %.0f%%", anomaly_rate * 100)
    logger.info("Region:       %s", region)
    logger.info("=====================================")

    # Verify stream exists
    try:
        info = kinesis.describe_stream_summary(StreamName=stream_name)
        status = info["StreamDescriptionSummary"]["StreamStatus"]
        shards = info["StreamDescriptionSummary"]["OpenShardCount"]
        logger.info("Stream status: %s | Shards: %d", status, shards)
        if status != "ACTIVE":
            logger.error("Stream is not ACTIVE — aborting")
            sys.exit(1)
    except ClientError as e:
        logger.error("Cannot access stream '%s': %s", stream_name, e)
        sys.exit(1)

    # Stats tracking
    total_sent = 0
    total_failed = 0
    total_anomalies = 0
    start_time = time.monotonic()
    iteration = 0

    while _running:
        # Check duration limit
        elapsed = time.monotonic() - start_time
        if duration > 0 and elapsed >= duration:
            logger.info("Duration limit reached (%.1fs elapsed)", elapsed)
            break

        iteration += 1
        batch_start = time.monotonic()

        # Generate a reading for each sensor
        readings = [generate_sensor_data(sid, anomaly_rate) for sid in sensor_ids]
        anomaly_count = sum(1 for r in readings if r["status"] == "ANOMALY")
        total_anomalies += anomaly_count

        # Send in batches of MAX_BATCH_SIZE (Kinesis limit: 500 records per PutRecords)
        batch_success = 0
        batch_failed = 0
        for i in range(0, len(readings), MAX_BATCH_SIZE):
            batch = readings[i:i + MAX_BATCH_SIZE]
            success, failed = send_to_kinesis_with_retry(kinesis, stream_name, batch)
            batch_success += success
            batch_failed += failed

        total_sent += batch_success
        total_failed += batch_failed

        # Log progress every 10 iterations
        if iteration % 10 == 0:
            rate = total_sent / max(elapsed, 0.001)
            logger.info(
                "Iter %4d | Sent: %6d | Failed: %d | Anomalies: %d | Rate: %.0f rec/s | Elapsed: %.0fs",
                iteration, total_sent, total_failed, total_anomalies, rate, elapsed,
            )
        elif anomaly_count > 0:
            logger.warning("ANOMALY detected: %d sensors in this batch", anomaly_count)

        # Sleep for remainder of interval
        batch_elapsed = time.monotonic() - batch_start
        sleep_time = max(0.0, send_interval - batch_elapsed)
        if sleep_time > 0:
            time.sleep(sleep_time)

    # Final stats
    total_elapsed = time.monotonic() - start_time
    logger.info("=== Simulator Stopped ===")
    logger.info("Total sent:      %d", total_sent)
    logger.info("Total failed:    %d", total_failed)
    logger.info("Total anomalies: %d (%.1f%%)", total_anomalies, 100 * total_anomalies / max(total_sent, 1))
    logger.info("Duration:        %.1fs", total_elapsed)
    logger.info("Average rate:    %.0f records/s", total_sent / max(total_elapsed, 0.001))


# ──────────────────────────────────────────────
# CLI entry point
# ──────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="IoT Sensor Simulator — sends data to Amazon Kinesis",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--stream-name", default=DEFAULT_STREAM_NAME, help="Kinesis stream name")
    parser.add_argument("--sensors", type=int, default=DEFAULT_NUM_SENSORS, help="Number of sensors to simulate")
    parser.add_argument("--interval", type=float, default=DEFAULT_SEND_INTERVAL, help="Seconds between batches")
    parser.add_argument("--duration", type=float, default=DEFAULT_DURATION, help="Run duration in seconds (0=forever)")
    parser.add_argument("--anomaly-rate", type=float, default=DEFAULT_ANOMALY_RATE, help="Fraction of anomalous readings (0.0-1.0)")
    parser.add_argument("--region", default="us-east-1", help="AWS region")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_simulator(
        stream_name=args.stream_name,
        num_sensors=args.sensors,
        send_interval=args.interval,
        duration=args.duration,
        anomaly_rate=args.anomaly_rate,
        region=args.region,
    )
