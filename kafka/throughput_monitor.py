"""
==============================================================================
kafka/throughput_monitor.py
Real-Time Kafka Topic Throughput & Bandwidth Monitoring Utility.

Measures dynamic offset changes across 30-second and 60-second time windows:
  Throughput (MSG/s) = (Ending_Offset - Starting_Offset) / Duration
  Data Bandwidth (KB/s) = (Throughput * Avg_Message_Size) / 1024

Features:
- Dynamically discovers all active topics on the cluster.
- Non-destructive: queries high-water mark offsets without consuming or resetting offsets.
- Handles partition-level skew and displays partition breakdown.
- Automatically handles unreachable brokers and empty topics.
==============================================================================
"""

import argparse
import logging
import os
import sys
import time
from typing import Dict, List, Optional, Tuple

try:
    from kafka import KafkaConsumer, TopicPartition
    from kafka.errors import KafkaError
except ImportError:
    print("Error: kafka-python is required. Install via 'pip install kafka-python'.", file=sys.stderr)
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("kafka_throughput_monitor")

# Approximate average message sizes in bytes by topic type
AVG_MESSAGE_SIZE_BYTES = {
    "crypto_klines_streaming": 520,
    "crypto_klines_historical": 520,
    "market_klines": 520,
    "market_trades": 340,
    "order_book_events": 1250,
    "ticker_events": 480,
    "alerts_events": 250,
}
DEFAULT_AVG_SIZE_BYTES = 500


def get_topic_offsets(consumer: KafkaConsumer, topics: List[str]) -> Dict[str, Dict[int, int]]:
    """Query current end offsets for each partition across all target topics."""
    result: Dict[str, Dict[int, int]] = {}
    for topic in topics:
        try:
            partitions = consumer.partitions_for_topic(topic)
            if not partitions:
                continue
            tps = [TopicPartition(topic, p) for p in sorted(list(partitions))]
            end_offsets = consumer.end_offsets(tps)
            result[topic] = {tp.partition: offset for tp, offset in end_offsets.items()}
        except Exception as exc:
            logger.warning("Could not query offsets for topic '%s': %s", topic, exc)
    return result


def measure_window(
    consumer: KafkaConsumer,
    topics: List[str],
    duration_seconds: int,
) -> Dict[str, Dict[str, float]]:
    """Measure throughput across duration_seconds window."""
    logger.info("Starting %d-second measurement window...", duration_seconds)
    t_start = time.time()
    start_offsets = get_topic_offsets(consumer, topics)

    time.sleep(duration_seconds)

    t_end = time.time()
    actual_duration = t_end - t_start
    end_offsets = get_topic_offsets(consumer, topics)

    metrics: Dict[str, Dict[str, float]] = {}

    for topic in topics:
        if topic not in start_offsets or topic not in end_offsets:
            continue
        p_start = start_offsets[topic]
        p_end = end_offsets[topic]

        total_delta = 0
        partition_deltas = {}
        total_end_offset = sum(p_end.values())

        for p, s_off in p_start.items():
            e_off = p_end.get(p, s_off)
            delta = e_off - s_off
            partition_deltas[p] = delta
            total_delta += delta

        rate_per_sec = total_delta / actual_duration
        rate_per_min = rate_per_sec * 60.0
        rate_per_hour = rate_per_sec * 3600.0

        avg_size = AVG_MESSAGE_SIZE_BYTES.get(topic, DEFAULT_AVG_SIZE_BYTES)
        kb_per_sec = (rate_per_sec * avg_size) / 1024.0
        mb_per_sec = kb_per_sec / 1024.0

        metrics[topic] = {
            "total_messages": float(total_end_offset),
            "delta": float(total_delta),
            "msg_per_sec": rate_per_sec,
            "msg_per_min": rate_per_min,
            "msg_per_hour": rate_per_hour,
            "kb_per_sec": kb_per_sec,
            "mb_per_sec": mb_per_sec,
            "partitions": float(len(p_end)),
            "avg_size_bytes": float(avg_size),
        }

    return metrics


def display_results(metrics: Dict[str, Dict[str, float]], duration: int) -> None:
    print(f"\n" + "=" * 95)
    print(f" Kafka Topic Throughput Report (Measurement Duration: {duration} Seconds)")
    print("=" * 95)
    print(f"{'Topic Name':<28} | {'Total Msgs':>11} | {'Δ Msgs':>8} | {'MSG/s':>9} | {'MSG/min':>10} | {'KB/s':>9} | {'MB/s':>8}")
    print("-" * 95)

    for topic, m in sorted(metrics.items()):
        print(f"{topic:<28} | {int(m['total_messages']):>11,d} | {int(m['delta']):>8,d} | {m['msg_per_sec']:>9.2f} | {m['msg_per_min']:>10.0f} | {m['kb_per_sec']:>9.2f} | {m['mb_per_sec']:>8.4f}")

    print("=" * 95 + "\n")


def run_monitor(args: argparse.Namespace) -> None:
    bootstrap = args.bootstrap_servers
    logger.info("Connecting to Kafka cluster at: %s", bootstrap)

    try:
        consumer = KafkaConsumer(
            bootstrap_servers=bootstrap,
            request_timeout_ms=10000,
            enable_auto_commit=False,
            group_id=f"throughput_monitor_{int(time.time())}",
        )
    except Exception as exc:
        logger.error("Failed to connect to Kafka broker '%s': %s", bootstrap, exc)
        print(f"\n[NOT VERIFIED] Kafka connection failed: {exc}")
        print(f"Ensure Kafka is running and reachable at {bootstrap}.")
        sys.exit(1)

    try:
        discovered_topics = consumer.topics()
        if not discovered_topics:
            logger.warning("No topics found on Kafka cluster.")
            return

        target_topics = [t for t in discovered_topics if not t.startswith("__")]
        logger.info("Discovered %d active application topics: %s", len(target_topics), sorted(list(target_topics)))

        # Measurement Window 1: 30 seconds
        results_30s = measure_window(consumer, target_topics, duration_seconds=args.duration_1)
        display_results(results_30s, args.duration_1)

        # Measurement Window 2: 60 seconds (if enabled)
        if args.duration_2 and args.duration_2 > 0:
            results_60s = measure_window(consumer, target_topics, duration_seconds=args.duration_2)
            display_results(results_60s, args.duration_2)

    finally:
        consumer.close()
        logger.info("Kafka monitor cleanly closed.")


def parse_args():
    parser = argparse.ArgumentParser(description="Real-Time Kafka Throughput & Bandwidth Monitor")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        help="Kafka bootstrap server (default: localhost:9094 from host, kafka:9092 inside docker)",
    )
    parser.add_argument("--duration-1", type=int, default=30, help="First measurement duration in seconds (default: 30)")
    parser.add_argument("--duration-2", type=int, default=60, help="Second measurement duration in seconds (default: 60)")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_monitor(args)
