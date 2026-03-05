#!/usr/bin/env python3

import json
import logging
from datetime import datetime
from typing import Optional

from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
    DeliveryGuarantee,
)
from pyflink.datastream.state import ValueStateDescriptor, MapStateDescriptor
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.common.typeinfo import Types as FlinkTypes


KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"
INPUT_TOPIC = "subscription-events"
OUTPUT_TOPIC = "mrr-metrics"
CONSUMER_GROUP = "flink-mrr-calculator"


class MRRCalculator(KeyedProcessFunction):
    def __init__(self):
        self.subscription_states = None
        self.current_mrr = None
        self.last_update_time = None

    def open(self, runtime_context: RuntimeContext):
        subscription_state_desc = MapStateDescriptor(
            "subscription_states",
            Types.STRING(),
            Types.STRING()
        )
        self.subscription_states = runtime_context.get_map_state(subscription_state_desc)

        mrr_state_desc = ValueStateDescriptor("current_mrr", Types.FLOAT())
        self.current_mrr = runtime_context.get_state(mrr_state_desc)

        last_update_desc = ValueStateDescriptor("last_update_time", Types.STRING())
        self.last_update_time = runtime_context.get_state(last_update_desc)

    def process_element(self, event: dict, ctx: KeyedProcessFunction.Context):
        event_type = event.get("event_type")
        subscription_id = event.get("subscription_id")
        price = event.get("price", 0)
        billing_period = event.get("billing_period", "monthly")
        currency = event.get("currency", "USD")
        timestamp = event.get("event_timestamp")

        monthly_price = self._normalize_to_monthly(price, billing_period)
        current_mrr = self.current_mrr.value() or 0.0
        mrr_delta = 0.0

        if event_type == "subscription_created":
            sub_info = {
                "price": price,
                "monthly_price": monthly_price,
                "billing_period": billing_period,
                "status": "active"
            }
            self.subscription_states.put(subscription_id, json.dumps(sub_info))
            mrr_delta = monthly_price

        elif event_type == "subscription_canceled":
            existing = self.subscription_states.get(subscription_id)
            if existing:
                sub_info = json.loads(existing)
                mrr_delta = -sub_info.get("monthly_price", monthly_price)
                sub_info["status"] = "canceled"
                self.subscription_states.put(subscription_id, json.dumps(sub_info))

        elif event_type == "subscription_upgraded":
            existing = self.subscription_states.get(subscription_id)
            if existing:
                sub_info = json.loads(existing)
                old_monthly = sub_info.get("monthly_price", 0)
                mrr_delta = monthly_price - old_monthly
                sub_info["price"] = price
                sub_info["monthly_price"] = monthly_price
                self.subscription_states.put(subscription_id, json.dumps(sub_info))
            else:
                mrr_delta = monthly_price
                sub_info = {
                    "price": price,
                    "monthly_price": monthly_price,
                    "billing_period": billing_period,
                    "status": "active"
                }
                self.subscription_states.put(subscription_id, json.dumps(sub_info))

        elif event_type == "subscription_downgraded":
            existing = self.subscription_states.get(subscription_id)
            if existing:
                sub_info = json.loads(existing)
                old_monthly = sub_info.get("monthly_price", 0)
                mrr_delta = monthly_price - old_monthly
                sub_info["price"] = price
                sub_info["monthly_price"] = monthly_price
                self.subscription_states.put(subscription_id, json.dumps(sub_info))

        new_mrr = current_mrr + mrr_delta
        self.current_mrr.update(new_mrr)
        self.last_update_time.update(timestamp)

        if mrr_delta != 0:
            output = {
                "currency": currency,
                "mrr": round(new_mrr, 2),
                "mrr_delta": round(mrr_delta, 2),
                "event_type": event_type,
                "subscription_id": subscription_id,
                "timestamp": timestamp,
                "processed_at": datetime.utcnow().isoformat() + "Z"
            }
            yield json.dumps(output)

    def _normalize_to_monthly(self, price: float, billing_period: str) -> float:
        if billing_period == "yearly":
            return price / 12
        return price


def parse_event(raw: str) -> Optional[dict]:
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        logging.warning(f"Failed to parse event: {raw}")
        return None


def extract_currency(event: dict) -> str:
    return event.get("currency", "USD")


def create_kafka_source(env: StreamExecutionEnvironment) -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(INPUT_TOPIC)
        .set_group_id(CONSUMER_GROUP)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def create_kafka_sink() -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(OUTPUT_TOPIC)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def main():
    logging.basicConfig(level=logging.INFO)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(60000)

    kafka_source = create_kafka_source(env)

    events = env.from_source(
        kafka_source,
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30)),
        "Kafka Source"
    )

    parsed_events = (
        events
        .map(parse_event, output_type=Types.MAP(Types.STRING(), Types.PICKLED_BYTE_ARRAY()))
        .filter(lambda x: x is not None)
    )

    mrr_updates = (
        parsed_events
        .key_by(extract_currency)
        .process(MRRCalculator(), output_type=Types.STRING())
    )

    kafka_sink = create_kafka_sink()
    mrr_updates.sink_to(kafka_sink)
    mrr_updates.print()

    env.execute("Real-time MRR Calculator")


if __name__ == "__main__":
    main()
