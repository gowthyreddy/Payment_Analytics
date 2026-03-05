#!/usr/bin/env python3

import json
import argparse
import sys
import time
from datetime import datetime, timedelta, timezone

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError, NoBrokersAvailable
except ImportError:
    print("Error: kafka-python not installed. Run: pip install kafka-python")
    sys.exit(1)

try:
    from synthetic_data import EventGenerator, generate_batch
except ImportError:
    print("Error: synthetic_data.py not found in current directory")
    sys.exit(1)


DEFAULT_BOOTSTRAP_SERVERS = "localhost:9094"
DEFAULT_TOPIC = "subscription-events"


class SubscriptionEventProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer = None
        self.bootstrap_servers = bootstrap_servers

    def connect(self, retries: int = 5, retry_delay: int = 5):
        for attempt in range(retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks='all',
                    retries=3,
                    max_in_flight_requests_per_connection=1,
                )
                print(f"Connected to Kafka at {self.bootstrap_servers}")
                return True
            except NoBrokersAvailable:
                if attempt < retries - 1:
                    print(f"Kafka not available, retrying in {retry_delay}s... ({attempt + 1}/{retries})")
                    time.sleep(retry_delay)
                else:
                    print("Failed to connect to Kafka after all retries")
                    return False
        return False

    def send_event(self, event: dict) -> bool:
        if not self.producer:
            print("Error: Not connected to Kafka")
            return False

        try:
            key = event.get("subscription_id", event.get("event_id"))
            future = self.producer.send(self.topic, key=key, value=event)
            future.get(timeout=10)
            return True
        except KafkaError as e:
            print(f"Failed to send event: {e}")
            return False

    def send_batch(self, events: list, show_progress: bool = True) -> int:
        if not self.producer:
            print("Error: Not connected to Kafka")
            return 0

        sent_count = 0
        total = len(events)

        for i, event in enumerate(events):
            if isinstance(event, str):
                event = json.loads(event)
            elif hasattr(event, 'to_json'):
                event = json.loads(event.to_json())

            key = event.get("subscription_id", event.get("event_id"))

            try:
                self.producer.send(self.topic, key=key, value=event)
                sent_count += 1

                if show_progress and (i + 1) % 100 == 0:
                    print(f"  Sent {i + 1}/{total} events...")

            except KafkaError as e:
                print(f"Failed to send event {i}: {e}")

        self.producer.flush()
        return sent_count

    def close(self):
        if self.producer:
            self.producer.flush()
            self.producer.close()
            print("Producer closed")


def produce_batch(args):
    producer = SubscriptionEventProducer(args.bootstrap_servers, args.topic)

    if not producer.connect():
        sys.exit(1)

    try:
        print(f"Generating {args.count} events over the last {args.days_back} days...")

        generator = EventGenerator(seed=args.seed)
        start_time = datetime.now(timezone.utc) - timedelta(days=args.days_back)
        events = generate_batch(
            generator,
            args.count,
            start_time,
            time_spread_hours=args.days_back * 24
        )

        print(f"Sending {len(events)} events to Kafka topic '{args.topic}'...")
        sent = producer.send_batch(events)

        print(f"\nCompleted: {sent}/{len(events)} events sent successfully")

    finally:
        producer.close()


def produce_stream(args):
    producer = SubscriptionEventProducer(args.bootstrap_servers, args.topic)

    if not producer.connect():
        sys.exit(1)

    generator = EventGenerator(seed=args.seed)
    interval = 1.0 / args.rate
    event_count = 0

    print(f"Streaming events at {args.rate}/sec to '{args.topic}'. Press Ctrl+C to stop.")

    try:
        while True:
            timestamp = datetime.now(timezone.utc)
            event = generator.generate_event(timestamp)

            if event:
                event_dict = json.loads(event.to_json())
                if producer.send_event(event_dict):
                    event_count += 1
                    if event_count % 10 == 0:
                        print(f"  Sent {event_count} events (latest: {event.event_type})")

            time.sleep(interval)

    except KeyboardInterrupt:
        print(f"\nStopped. Total events sent: {event_count}")
    finally:
        producer.close()


def produce_from_file(args):
    producer = SubscriptionEventProducer(args.bootstrap_servers, args.topic)

    if not producer.connect():
        sys.exit(1)

    try:
        print(f"Reading events from {args.input}...")

        events = []
        with open(args.input, 'r') as f:
            for line in f:
                line = line.strip()
                if line:
                    events.append(json.loads(line))

        print(f"Sending {len(events)} events to Kafka topic '{args.topic}'...")
        sent = producer.send_batch(events)

        print(f"\nCompleted: {sent}/{len(events)} events sent successfully")

    finally:
        producer.close()


def main():
    parser = argparse.ArgumentParser(description="Kafka Producer for Subscription Events")

    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)

    subparsers = parser.add_subparsers(dest="command", help="Commands")

    batch_parser = subparsers.add_parser("batch", help="Generate and send a batch of events")
    batch_parser.add_argument("--count", type=int, default=1000)
    batch_parser.add_argument("--days-back", type=int, default=30)
    batch_parser.add_argument("--seed", type=int, default=None)

    stream_parser = subparsers.add_parser("stream", help="Continuously stream events")
    stream_parser.add_argument("--rate", type=float, default=1.0)
    stream_parser.add_argument("--seed", type=int, default=None)

    file_parser = subparsers.add_parser("file", help="Send events from a file")
    file_parser.add_argument("--input", required=True)

    args = parser.parse_args()

    if args.command == "batch":
        produce_batch(args)
    elif args.command == "stream":
        produce_stream(args)
    elif args.command == "file":
        produce_from_file(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
