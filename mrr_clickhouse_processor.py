#!/usr/bin/env python3

import json
import argparse
import signal
import sys
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Dict, Optional, List
import time

from kafka import KafkaConsumer

try:
    import clickhouse_connect
    from clickhouse_connect.driver.client import Client
except ImportError:
    print("Error: clickhouse-connect not installed. Run: pip install clickhouse-connect")
    sys.exit(1)


KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
INPUT_TOPIC = "subscription-events"
CONSUMER_GROUP = "mrr-clickhouse-processor"

CLICKHOUSE_HOST = "localhost"
CLICKHOUSE_PORT = 8123
CLICKHOUSE_DATABASE = "billing_analytics"


@dataclass
class SubscriptionState:
    subscription_id: str
    customer_id: str
    price: float
    monthly_price: float
    billing_period: str
    status: str
    plan_id: str
    plan_name: str
    currency: str
    created_at: str
    updated_at: str = ""


@dataclass
class CurrencyMRRState:
    currency: str
    current_mrr: float = 0.0
    active_subscriptions: int = 0
    subscriptions: Dict[str, SubscriptionState] = field(default_factory=dict)
    last_updated: str = ""
    total_created: int = 0
    total_canceled: int = 0
    total_upgrades: int = 0
    total_downgrades: int = 0


class MRRStateStore:
    def __init__(self):
        self.states: Dict[str, CurrencyMRRState] = {}

    def get_state(self, currency: str) -> CurrencyMRRState:
        if currency not in self.states:
            self.states[currency] = CurrencyMRRState(currency=currency)
        return self.states[currency]

    def get_all_states(self) -> Dict[str, CurrencyMRRState]:
        return dict(self.states)


class ClickHouseWriter:
    def __init__(self, host: str, port: int, database: str):
        self.host = host
        self.port = port
        self.database = database
        self.client: Optional[Client] = None

        self.events_buffer: List[dict] = []
        self.snapshots_buffer: List[dict] = []
        self.subscription_states_buffer: List[dict] = []

        self.batch_size = 100
        self.last_flush = time.time()
        self.flush_interval = 5

    def connect(self, retries: int = 5, retry_delay: int = 3) -> bool:
        for attempt in range(retries):
            try:
                self.client = clickhouse_connect.get_client(
                    host=self.host,
                    port=self.port,
                    database=self.database
                )
                self.client.query("SELECT 1")
                print(f"Connected to ClickHouse at {self.host}:{self.port}/{self.database}")
                return True
            except Exception as e:
                if attempt < retries - 1:
                    print(f"ClickHouse not available ({e}), retrying in {retry_delay}s... ({attempt + 1}/{retries})")
                    time.sleep(retry_delay)
                else:
                    print(f"Failed to connect to ClickHouse: {e}")
                    return False
        return False

    def write_event(self, event: dict):
        self.events_buffer.append(event)
        self._check_flush()

    def write_mrr_snapshot(self, snapshot: dict):
        self.snapshots_buffer.append(snapshot)
        self._check_flush()

    def write_subscription_state(self, sub_state: SubscriptionState):
        self.subscription_states_buffer.append({
            "subscription_id": sub_state.subscription_id,
            "customer_id": sub_state.customer_id,
            "plan_id": sub_state.plan_id,
            "plan_name": sub_state.plan_name,
            "price": sub_state.price,
            "monthly_price": sub_state.monthly_price,
            "currency": sub_state.currency,
            "billing_period": sub_state.billing_period,
            "status": sub_state.status,
            "created_at": sub_state.created_at,
            "updated_at": sub_state.updated_at or datetime.now(timezone.utc).isoformat(),
            "canceled_at": None,
            "cancellation_reason": None
        })
        self._check_flush()

    def _check_flush(self):
        should_flush = (
            len(self.events_buffer) >= self.batch_size or
            len(self.snapshots_buffer) >= self.batch_size or
            (time.time() - self.last_flush) > self.flush_interval
        )
        if should_flush:
            self.flush()

    def flush(self):
        if not self.client:
            return

        try:
            if self.events_buffer:
                self._insert_events(self.events_buffer)
                self.events_buffer = []

            if self.snapshots_buffer:
                self._insert_snapshots(self.snapshots_buffer)
                self.snapshots_buffer = []

            if self.subscription_states_buffer:
                self._insert_subscription_states(self.subscription_states_buffer)
                self.subscription_states_buffer = []

            self.last_flush = time.time()

        except Exception as e:
            print(f"Error flushing to ClickHouse: {e}")

    def _insert_events(self, events: List[dict]):
        rows = []
        for e in events:
            rows.append([
                e.get("event_id", ""),
                e.get("event_type", ""),
                e.get("event_timestamp", ""),
                e.get("subscription_id", ""),
                e.get("customer_id", ""),
                e.get("plan_id", ""),
                e.get("plan_name", ""),
                float(e.get("price", 0)),
                e.get("currency", "USD"),
                e.get("billing_period", "monthly"),
                e.get("effective_date", e.get("event_timestamp", "")),
                e.get("previous_plan_id"),
                float(e.get("previous_price")) if e.get("previous_price") else None,
                e.get("cancellation_reason"),
                float(e.get("payment_amount")) if e.get("payment_amount") else None,
                e.get("payment_status"),
                e.get("trial_end"),
                json.dumps(e.get("metadata", {}))
            ])

        self.client.insert(
            "subscription_events",
            rows,
            column_names=[
                "event_id", "event_type", "event_timestamp", "subscription_id",
                "customer_id", "plan_id", "plan_name", "price", "currency",
                "billing_period", "effective_date", "previous_plan_id",
                "previous_price", "cancellation_reason", "payment_amount",
                "payment_status", "trial_end", "metadata"
            ]
        )

    def _insert_snapshots(self, snapshots: List[dict]):
        rows = []
        for s in snapshots:
            rows.append([
                s.get("timestamp", ""),
                s.get("currency", "USD"),
                float(s.get("mrr", 0)),
                float(s.get("mrr_delta", 0)),
                int(s.get("active_subscriptions", 0)),
                s.get("event_type", ""),
                s.get("subscription_id", ""),
                int(s.get("total_created", 0)),
                int(s.get("total_canceled", 0)),
                int(s.get("total_upgrades", 0)),
                int(s.get("total_downgrades", 0))
            ])

        self.client.insert(
            "mrr_snapshots",
            rows,
            column_names=[
                "snapshot_timestamp", "currency", "mrr", "mrr_delta",
                "active_subscriptions", "trigger_event_type", "trigger_subscription_id",
                "total_created", "total_canceled", "total_upgrades", "total_downgrades"
            ]
        )

    def _insert_subscription_states(self, states: List[dict]):
        rows = []
        for s in states:
            rows.append([
                s["subscription_id"],
                s["customer_id"],
                s["plan_id"],
                s["plan_name"],
                float(s["price"]),
                float(s["monthly_price"]),
                s["currency"],
                s["billing_period"],
                s["status"],
                s["created_at"],
                s["updated_at"],
                s.get("canceled_at"),
                s.get("cancellation_reason")
            ])

        self.client.insert(
            "subscription_state",
            rows,
            column_names=[
                "subscription_id", "customer_id", "plan_id", "plan_name",
                "price", "monthly_price", "currency", "billing_period",
                "status", "created_at", "updated_at", "canceled_at", "cancellation_reason"
            ]
        )

    def close(self):
        self.flush()
        if self.client:
            self.client.close()


class MRRProcessor:
    def __init__(self, clickhouse_writer: Optional[ClickHouseWriter] = None):
        self.state_store = MRRStateStore()
        self.clickhouse = clickhouse_writer
        self.events_processed = 0

    def normalize_to_monthly(self, price: float, billing_period: str) -> float:
        if billing_period == "yearly":
            return price / 12
        return price

    def process_event(self, event: dict) -> Optional[dict]:
        event_type = event.get("event_type")
        subscription_id = event.get("subscription_id")
        customer_id = event.get("customer_id")
        price = event.get("price", 0)
        billing_period = event.get("billing_period", "monthly")
        currency = event.get("currency", "USD")
        timestamp = event.get("event_timestamp", "")
        plan_id = event.get("plan_id", "")
        plan_name = event.get("plan_name", "")

        if self.clickhouse:
            self.clickhouse.write_event(event)

        state = self.state_store.get_state(currency)
        monthly_price = self.normalize_to_monthly(price, billing_period)
        mrr_delta = 0.0

        if event_type == "subscription_created":
            sub_state = SubscriptionState(
                subscription_id=subscription_id,
                customer_id=customer_id,
                price=price,
                monthly_price=monthly_price,
                billing_period=billing_period,
                status="active",
                plan_id=plan_id,
                plan_name=plan_name,
                currency=currency,
                created_at=timestamp,
                updated_at=timestamp
            )
            state.subscriptions[subscription_id] = sub_state
            state.active_subscriptions += 1
            state.total_created += 1
            mrr_delta = monthly_price

            if self.clickhouse:
                self.clickhouse.write_subscription_state(sub_state)

        elif event_type == "subscription_canceled":
            if subscription_id in state.subscriptions:
                sub_state = state.subscriptions[subscription_id]
                mrr_delta = -sub_state.monthly_price
                sub_state.status = "canceled"
                sub_state.updated_at = timestamp
                state.active_subscriptions -= 1
                state.total_canceled += 1

                if self.clickhouse:
                    self.clickhouse.write_subscription_state(sub_state)
            else:
                mrr_delta = -monthly_price
                state.total_canceled += 1

        elif event_type == "subscription_upgraded":
            if subscription_id in state.subscriptions:
                sub_state = state.subscriptions[subscription_id]
                old_monthly = sub_state.monthly_price
                mrr_delta = monthly_price - old_monthly
                sub_state.price = price
                sub_state.monthly_price = monthly_price
                sub_state.plan_id = plan_id
                sub_state.plan_name = plan_name
                sub_state.updated_at = timestamp

                if self.clickhouse:
                    self.clickhouse.write_subscription_state(sub_state)
            else:
                mrr_delta = monthly_price
                sub_state = SubscriptionState(
                    subscription_id=subscription_id,
                    customer_id=customer_id,
                    price=price,
                    monthly_price=monthly_price,
                    billing_period=billing_period,
                    status="active",
                    plan_id=plan_id,
                    plan_name=plan_name,
                    currency=currency,
                    created_at=timestamp,
                    updated_at=timestamp
                )
                state.subscriptions[subscription_id] = sub_state
                state.active_subscriptions += 1

                if self.clickhouse:
                    self.clickhouse.write_subscription_state(sub_state)
            state.total_upgrades += 1

        elif event_type == "subscription_downgraded":
            if subscription_id in state.subscriptions:
                sub_state = state.subscriptions[subscription_id]
                old_monthly = sub_state.monthly_price
                mrr_delta = monthly_price - old_monthly
                sub_state.price = price
                sub_state.monthly_price = monthly_price
                sub_state.plan_id = plan_id
                sub_state.plan_name = plan_name
                sub_state.updated_at = timestamp

                if self.clickhouse:
                    self.clickhouse.write_subscription_state(sub_state)
            state.total_downgrades += 1

        if mrr_delta != 0:
            state.current_mrr += mrr_delta
            state.last_updated = timestamp
            self.events_processed += 1

            snapshot = {
                "currency": currency,
                "mrr": round(state.current_mrr, 2),
                "mrr_delta": round(mrr_delta, 2),
                "active_subscriptions": state.active_subscriptions,
                "event_type": event_type,
                "subscription_id": subscription_id,
                "timestamp": timestamp,
                "total_created": state.total_created,
                "total_canceled": state.total_canceled,
                "total_upgrades": state.total_upgrades,
                "total_downgrades": state.total_downgrades,
            }

            if self.clickhouse:
                self.clickhouse.write_mrr_snapshot(snapshot)

            return snapshot

        return None

    def get_summary(self) -> dict:
        summary = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "events_processed": self.events_processed,
            "currencies": {}
        }

        for currency, state in self.state_store.get_all_states().items():
            summary["currencies"][currency] = {
                "mrr": round(state.current_mrr, 2),
                "active_subscriptions": state.active_subscriptions,
                "total_created": state.total_created,
                "total_canceled": state.total_canceled,
                "total_upgrades": state.total_upgrades,
                "total_downgrades": state.total_downgrades,
            }

        return summary


class MRRStreamingJob:
    def __init__(
        self,
        bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
        input_topic: str = INPUT_TOPIC,
        group_id: str = CONSUMER_GROUP,
        from_beginning: bool = False,
        clickhouse_host: str = CLICKHOUSE_HOST,
        clickhouse_port: int = CLICKHOUSE_PORT,
        clickhouse_database: str = CLICKHOUSE_DATABASE
    ):
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.group_id = group_id
        self.from_beginning = from_beginning

        self.clickhouse_writer = ClickHouseWriter(
            clickhouse_host, clickhouse_port, clickhouse_database
        )
        self.processor = MRRProcessor(self.clickhouse_writer)
        self.consumer = None
        self.running = False

    def start(self):
        if not self.clickhouse_writer.connect():
            print("Warning: Running without ClickHouse")
            self.processor.clickhouse = None

        auto_offset_reset = "earliest" if self.from_beginning else "latest"

        self.consumer = KafkaConsumer(
            self.input_topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        print(f"Connected to Kafka at {self.bootstrap_servers}")
        print(f"Consuming from: {self.input_topic}")
        print(f"Starting from: {'beginning' if self.from_beginning else 'latest'}")
        print("-" * 60)

    def run(self):
        self.running = True
        event_count = 0
        mrr_update_count = 0

        print("Processing events... (Ctrl+C to stop)\n")

        try:
            for message in self.consumer:
                if not self.running:
                    break

                event = message.value
                event_count += 1

                mrr_update = self.processor.process_event(event)

                if mrr_update:
                    mrr_update_count += 1
                    print(
                        f"[{mrr_update['currency']}] "
                        f"MRR: ${mrr_update['mrr']:,.2f} "
                        f"(Δ ${mrr_update['mrr_delta']:+,.2f}) "
                        f"| {mrr_update['event_type']} "
                        f"| Active: {mrr_update['active_subscriptions']}"
                    )

                if event_count % 100 == 0:
                    print(f"\n--- Processed {event_count} events, {mrr_update_count} MRR updates ---")
                    if self.clickhouse_writer:
                        self.clickhouse_writer.flush()
                    print()

        except KeyboardInterrupt:
            print("\n\nStopping...")
        finally:
            self.stop()

    def stop(self):
        self.running = False

        if self.consumer:
            self.consumer.close()

        if self.clickhouse_writer:
            self.clickhouse_writer.close()

        print("\n" + "=" * 60)
        print("FINAL MRR SUMMARY")
        print("=" * 60)

        summary = self.processor.get_summary()
        print(f"Total events processed: {summary['events_processed']}")
        print()

        for currency, data in summary["currencies"].items():
            print(f"{currency}:")
            print(f"  MRR:                  ${data['mrr']:,.2f}")
            print(f"  Active Subscriptions: {data['active_subscriptions']}")
            print(f"  Total Created:        {data['total_created']}")
            print(f"  Total Canceled:       {data['total_canceled']}")
            print()

        print("\nData written to ClickHouse tables:")
        print("  - billing_analytics.subscription_events")
        print("  - billing_analytics.mrr_snapshots")
        print("  - billing_analytics.subscription_state")


def main():
    parser = argparse.ArgumentParser(description="MRR Stream Processor with ClickHouse")

    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--input-topic", default=INPUT_TOPIC)
    parser.add_argument("--group-id", default=CONSUMER_GROUP)
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--clickhouse-host", default=CLICKHOUSE_HOST)
    parser.add_argument("--clickhouse-port", type=int, default=CLICKHOUSE_PORT)
    parser.add_argument("--clickhouse-database", default=CLICKHOUSE_DATABASE)

    args = parser.parse_args()

    job = MRRStreamingJob(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        clickhouse_host=args.clickhouse_host,
        clickhouse_port=args.clickhouse_port,
        clickhouse_database=args.clickhouse_database
    )

    def signal_handler(_sig, _frame):
        job.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    job.start()
    job.run()


if __name__ == "__main__":
    main()
