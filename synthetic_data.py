#!/usr/bin/env python3

import json
import random
import uuid
import argparse
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, asdict
from typing import Optional
import time
import sys


PLANS = [
    {"id": "plan_starter", "name": "Starter", "price": 9.99},
    {"id": "plan_pro", "name": "Pro", "price": 29.99},
    {"id": "plan_business", "name": "Business", "price": 99.99},
    {"id": "plan_enterprise", "name": "Enterprise", "price": 299.99},
]

CURRENCIES = ["USD", "EUR", "GBP"]

CANCELLATION_REASONS = [
    "too_expensive",
    "not_using",
    "switched_competitor",
    "missing_features",
    "poor_support",
    "temporary_pause",
]

EVENT_TYPES = [
    "subscription_created",
    "subscription_upgraded",
    "subscription_downgraded",
    "subscription_canceled",
    "subscription_renewed",
    "payment_succeeded",
    "payment_failed",
]


@dataclass
class SubscriptionEvent:
    event_id: str
    event_type: str
    event_timestamp: str
    subscription_id: str
    customer_id: str
    plan_id: str
    plan_name: str
    price: float
    currency: str
    billing_period: str
    effective_date: str
    previous_plan_id: Optional[str] = None
    previous_price: Optional[float] = None
    cancellation_reason: Optional[str] = None
    payment_amount: Optional[float] = None
    payment_status: Optional[str] = None
    trial_end: Optional[str] = None
    metadata: Optional[dict] = None

    def to_json(self) -> str:
        return json.dumps(asdict(self), default=str)


class SubscriptionState:
    def __init__(self):
        self.active_subscriptions = {}
        self.customers = {}

    def create_customer(self, timestamp: datetime) -> str:
        customer_id = f"cus_{uuid.uuid4().hex[:16]}"
        self.customers[customer_id] = {
            "id": customer_id,
            "created_at": timestamp,
            "subscription_count": 0,
        }
        return customer_id

    def get_or_create_customer(self, timestamp: datetime) -> str:
        if not self.customers:
            return self.create_customer(timestamp)
        if random.random() < 0.7:
            return random.choice(list(self.customers.keys()))
        return self.create_customer(timestamp)

    def create_subscription(self, customer_id: str, plan: dict, timestamp: datetime) -> dict:
        subscription_id = f"sub_{uuid.uuid4().hex[:16]}"
        currency = random.choice(CURRENCIES)
        billing_period = random.choices(["monthly", "yearly"], weights=[0.8, 0.2])[0]

        trial_end = None
        if random.random() < 0.2:
            trial_end = (timestamp + timedelta(days=14)).isoformat() + "Z"

        sub_info = {
            "subscription_id": subscription_id,
            "customer_id": customer_id,
            "plan": plan,
            "currency": currency,
            "billing_period": billing_period,
            "created_at": timestamp,
            "trial_end": trial_end,
            "status": "active",
        }

        self.active_subscriptions[subscription_id] = sub_info
        return sub_info

    def get_active_subscription(self) -> Optional[dict]:
        active = [s for s in self.active_subscriptions.values() if s["status"] == "active"]
        if not active:
            return None
        return random.choice(active)

    def cancel_subscription(self, subscription_id: str):
        if subscription_id in self.active_subscriptions:
            self.active_subscriptions[subscription_id]["status"] = "canceled"


class EventGenerator:
    def __init__(self, seed: Optional[int] = None):
        if seed is not None:
            random.seed(seed)
        self.state = SubscriptionState()
        self.event_counter = 0

    def _make_timestamp(self, base_time: datetime, jitter_seconds: int = 0) -> str:
        if jitter_seconds:
            base_time += timedelta(seconds=random.randint(0, jitter_seconds))
        return base_time.isoformat().replace("+00:00", "Z")

    def generate_subscription_created(self, timestamp: datetime) -> SubscriptionEvent:
        customer_id = self.state.get_or_create_customer(timestamp)
        plan = random.choices(PLANS, weights=[0.4, 0.35, 0.2, 0.05])[0]
        sub_info = self.state.create_subscription(customer_id, plan, timestamp)

        return SubscriptionEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            event_type="subscription_created",
            event_timestamp=self._make_timestamp(timestamp),
            subscription_id=sub_info["subscription_id"],
            customer_id=customer_id,
            plan_id=plan["id"],
            plan_name=plan["name"],
            price=plan["price"],
            currency=sub_info["currency"],
            billing_period=sub_info["billing_period"],
            effective_date=self._make_timestamp(timestamp),
            trial_end=sub_info["trial_end"],
            metadata={"source": random.choice(["website", "api", "mobile", "sales"])},
        )

    def generate_subscription_upgraded(self, timestamp: datetime) -> Optional[SubscriptionEvent]:
        sub_info = self.state.get_active_subscription()
        if not sub_info:
            return None

        current_plan_idx = next(
            (i for i, p in enumerate(PLANS) if p["id"] == sub_info["plan"]["id"]), 0
        )

        if current_plan_idx >= len(PLANS) - 1:
            return None

        new_plan = random.choice(PLANS[current_plan_idx + 1:])
        old_plan = sub_info["plan"]
        sub_info["plan"] = new_plan

        return SubscriptionEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            event_type="subscription_upgraded",
            event_timestamp=self._make_timestamp(timestamp),
            subscription_id=sub_info["subscription_id"],
            customer_id=sub_info["customer_id"],
            plan_id=new_plan["id"],
            plan_name=new_plan["name"],
            price=new_plan["price"],
            currency=sub_info["currency"],
            billing_period=sub_info["billing_period"],
            effective_date=self._make_timestamp(timestamp),
            previous_plan_id=old_plan["id"],
            previous_price=old_plan["price"],
        )

    def generate_subscription_downgraded(self, timestamp: datetime) -> Optional[SubscriptionEvent]:
        sub_info = self.state.get_active_subscription()
        if not sub_info:
            return None

        current_plan_idx = next(
            (i for i, p in enumerate(PLANS) if p["id"] == sub_info["plan"]["id"]), 0
        )

        if current_plan_idx <= 0:
            return None

        new_plan = random.choice(PLANS[:current_plan_idx])
        old_plan = sub_info["plan"]
        sub_info["plan"] = new_plan

        return SubscriptionEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            event_type="subscription_downgraded",
            event_timestamp=self._make_timestamp(timestamp),
            subscription_id=sub_info["subscription_id"],
            customer_id=sub_info["customer_id"],
            plan_id=new_plan["id"],
            plan_name=new_plan["name"],
            price=new_plan["price"],
            currency=sub_info["currency"],
            billing_period=sub_info["billing_period"],
            effective_date=self._make_timestamp(timestamp),
            previous_plan_id=old_plan["id"],
            previous_price=old_plan["price"],
        )

    def generate_subscription_canceled(self, timestamp: datetime) -> Optional[SubscriptionEvent]:
        sub_info = self.state.get_active_subscription()
        if not sub_info:
            return None

        self.state.cancel_subscription(sub_info["subscription_id"])

        return SubscriptionEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            event_type="subscription_canceled",
            event_timestamp=self._make_timestamp(timestamp),
            subscription_id=sub_info["subscription_id"],
            customer_id=sub_info["customer_id"],
            plan_id=sub_info["plan"]["id"],
            plan_name=sub_info["plan"]["name"],
            price=sub_info["plan"]["price"],
            currency=sub_info["currency"],
            billing_period=sub_info["billing_period"],
            effective_date=self._make_timestamp(timestamp),
            cancellation_reason=random.choice(CANCELLATION_REASONS),
        )

    def generate_subscription_renewed(self, timestamp: datetime) -> Optional[SubscriptionEvent]:
        sub_info = self.state.get_active_subscription()
        if not sub_info:
            return None

        return SubscriptionEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            event_type="subscription_renewed",
            event_timestamp=self._make_timestamp(timestamp),
            subscription_id=sub_info["subscription_id"],
            customer_id=sub_info["customer_id"],
            plan_id=sub_info["plan"]["id"],
            plan_name=sub_info["plan"]["name"],
            price=sub_info["plan"]["price"],
            currency=sub_info["currency"],
            billing_period=sub_info["billing_period"],
            effective_date=self._make_timestamp(timestamp),
        )

    def generate_payment_event(self, timestamp: datetime, success: bool = True) -> Optional[SubscriptionEvent]:
        sub_info = self.state.get_active_subscription()
        if not sub_info:
            return None

        price = sub_info["plan"]["price"]
        if sub_info["billing_period"] == "yearly":
            price = price * 12 * 0.85

        return SubscriptionEvent(
            event_id=f"evt_{uuid.uuid4().hex[:16]}",
            event_type="payment_succeeded" if success else "payment_failed",
            event_timestamp=self._make_timestamp(timestamp),
            subscription_id=sub_info["subscription_id"],
            customer_id=sub_info["customer_id"],
            plan_id=sub_info["plan"]["id"],
            plan_name=sub_info["plan"]["name"],
            price=sub_info["plan"]["price"],
            currency=sub_info["currency"],
            billing_period=sub_info["billing_period"],
            effective_date=self._make_timestamp(timestamp),
            payment_amount=round(price, 2),
            payment_status="succeeded" if success else "failed",
        )

    def generate_event(self, timestamp: datetime) -> Optional[SubscriptionEvent]:
        if not self.state.active_subscriptions:
            return self.generate_subscription_created(timestamp)

        event_weights = {
            "subscription_created": 0.25,
            "subscription_upgraded": 0.08,
            "subscription_downgraded": 0.05,
            "subscription_canceled": 0.07,
            "subscription_renewed": 0.15,
            "payment_succeeded": 0.35,
            "payment_failed": 0.05,
        }

        event_type = random.choices(
            list(event_weights.keys()),
            weights=list(event_weights.values())
        )[0]

        generators = {
            "subscription_created": self.generate_subscription_created,
            "subscription_upgraded": self.generate_subscription_upgraded,
            "subscription_downgraded": self.generate_subscription_downgraded,
            "subscription_canceled": self.generate_subscription_canceled,
            "subscription_renewed": self.generate_subscription_renewed,
            "payment_succeeded": lambda ts: self.generate_payment_event(ts, True),
            "payment_failed": lambda ts: self.generate_payment_event(ts, False),
        }

        event = generators[event_type](timestamp)
        if event is None:
            event = self.generate_subscription_created(timestamp)

        return event


def generate_batch(generator: EventGenerator, count: int, start_time: datetime,
                   time_spread_hours: int = 24) -> list[SubscriptionEvent]:
    events = []
    for i in range(count):
        offset_seconds = int((time_spread_hours * 3600) * (i / count))
        timestamp = start_time + timedelta(seconds=offset_seconds)
        event = generator.generate_event(timestamp)
        if event:
            events.append(event)
    return events


def stream_events(generator: EventGenerator, rate_per_second: float = 1.0):
    interval = 1.0 / rate_per_second
    while True:
        timestamp = datetime.now(timezone.utc)
        event = generator.generate_event(timestamp)
        if event:
            print(event.to_json(), flush=True)
        time.sleep(interval)


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic subscription events")
    parser.add_argument("--mode", choices=["batch", "stream"], default="batch")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=1.0)
    parser.add_argument("--days-back", type=int, default=30)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--output", type=str, default=None)

    args = parser.parse_args()
    generator = EventGenerator(seed=args.seed)

    if args.mode == "batch":
        start_time = datetime.now(timezone.utc) - timedelta(days=args.days_back)
        events = generate_batch(
            generator,
            args.count,
            start_time,
            time_spread_hours=args.days_back * 24
        )

        output = sys.stdout
        if args.output:
            output = open(args.output, "w")

        for event in events:
            print(event.to_json(), file=output)

        if args.output:
            output.close()
            print(f"Generated {len(events)} events to {args.output}", file=sys.stderr)
        else:
            print(f"Generated {len(events)} events", file=sys.stderr)

    else:
        print(f"Streaming events at {args.rate}/sec. Press Ctrl+C to stop.", file=sys.stderr)
        try:
            stream_events(generator, rate_per_second=args.rate)
        except KeyboardInterrupt:
            print("\nStopped.", file=sys.stderr)


if __name__ == "__main__":
    main()
