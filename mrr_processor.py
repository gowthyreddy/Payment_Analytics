#!/usr/bin/env python3

import json
import argparse
import signal
import sys
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Dict, Optional
from collections import defaultdict

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError


KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
INPUT_TOPIC = "subscription-events"
OUTPUT_TOPIC = "mrr-metrics"
CONSUMER_GROUP = "mrr-processor"


@dataclass
class SubscriptionState:
    subscription_id: str
    customer_id: str
    price: float
    monthly_price: float
    billing_period: str
    status: str
    plan_id: str
    created_at: str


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
        self.states: Dict[str, CurrencyMRRState] = defaultdict(
            lambda: CurrencyMRRState(currency="")
        )

    def get_state(self, currency: str) -> CurrencyMRRState:
        if currency not in self.states:
            self.states[currency] = CurrencyMRRState(currency=currency)
        return self.states[currency]

    def get_all_states(self) -> Dict[str, CurrencyMRRState]:
        return dict(self.states)

    def get_total_mrr(self) -> Dict[str, float]:
        return {currency: state.current_mrr for currency, state in self.states.items()}


class MRRProcessor:
    def __init__(self):
        self.state_store = MRRStateStore()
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

        state = self.state_store.get_state(currency)
        state.currency = currency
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
                created_at=timestamp
            )
            state.subscriptions[subscription_id] = sub_state
            state.active_subscriptions += 1
            state.total_created += 1
            mrr_delta = monthly_price

        elif event_type == "subscription_canceled":
            if subscription_id in state.subscriptions:
                sub_state = state.subscriptions[subscription_id]
                mrr_delta = -sub_state.monthly_price
                sub_state.status = "canceled"
                state.active_subscriptions -= 1
                state.total_canceled += 1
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
            else:
                sub_state = SubscriptionState(
                    subscription_id=subscription_id,
                    customer_id=customer_id,
                    price=price,
                    monthly_price=monthly_price,
                    billing_period=billing_period,
                    status="active",
                    plan_id=plan_id,
                    created_at=timestamp
                )
                state.subscriptions[subscription_id] = sub_state
                state.active_subscriptions += 1
                mrr_delta = monthly_price
            state.total_upgrades += 1

        elif event_type == "subscription_downgraded":
            if subscription_id in state.subscriptions:
                sub_state = state.subscriptions[subscription_id]
                old_monthly = sub_state.monthly_price
                mrr_delta = monthly_price - old_monthly
                sub_state.price = price
                sub_state.monthly_price = monthly_price
                sub_state.plan_id = plan_id
            state.total_downgrades += 1

        if mrr_delta != 0:
            state.current_mrr += mrr_delta
            state.last_updated = timestamp
            self.events_processed += 1

            return {
                "currency": currency,
                "mrr": round(state.current_mrr, 2),
                "mrr_delta": round(mrr_delta, 2),
                "active_subscriptions": state.active_subscriptions,
                "event_type": event_type,
                "subscription_id": subscription_id,
                "event_timestamp": timestamp,
                "processed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "metrics": {
                    "total_created": state.total_created,
                    "total_canceled": state.total_canceled,
                    "total_upgrades": state.total_upgrades,
                    "total_downgrades": state.total_downgrades,
                }
            }

        return None

    def get_summary(self) -> dict:
        summary = {
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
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
        output_topic: str = OUTPUT_TOPIC,
        group_id: str = CONSUMER_GROUP,
        from_beginning: bool = False,
        produce_output: bool = True
    ):
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.group_id = group_id
        self.from_beginning = from_beginning
        self.produce_output = produce_output

        self.processor = MRRProcessor()
        self.consumer = None
        self.producer = None
        self.running = False

    def start(self):
        auto_offset_reset = "earliest" if self.from_beginning else "latest"

        self.consumer = KafkaConsumer(
            self.input_topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        if self.produce_output:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda x: json.dumps(x).encode("utf-8")
            )

        print(f"Connected to Kafka at {self.bootstrap_servers}")
        print(f"Consuming from: {self.input_topic}")
        if self.produce_output:
            print(f"Producing to: {self.output_topic}")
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

                    if self.producer:
                        self.producer.send(self.output_topic, mrr_update)

                if event_count % 100 == 0:
                    print(f"\n--- Processed {event_count} events, {mrr_update_count} MRR updates ---\n")

        except KeyboardInterrupt:
            print("\n\nStopping...")
        finally:
            self.stop()

    def stop(self):
        self.running = False

        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.flush()
            self.producer.close()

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
            print(f"  Total Upgrades:       {data['total_upgrades']}")
            print(f"  Total Downgrades:     {data['total_downgrades']}")
            print()


def main():
    parser = argparse.ArgumentParser(description="Real-time MRR Stream Processor")

    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--input-topic", default=INPUT_TOPIC)
    parser.add_argument("--output-topic", default=OUTPUT_TOPIC)
    parser.add_argument("--group-id", default=CONSUMER_GROUP)
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--no-output", action="store_true")

    args = parser.parse_args()

    job = MRRStreamingJob(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        produce_output=not args.no_output
    )

    def signal_handler(sig, frame):
        job.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    job.start()
    job.run()


if __name__ == "__main__":
    main()
