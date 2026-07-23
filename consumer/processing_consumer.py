import json
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer


BOOTSTRAP = "localhost:9092"
RAW_TOPIC = "flight_raw_events"
PROCESSED_TOPIC = "flight_processed_events"
DLQ_TOPIC = "flight_dlq"


def iso_utc_now():
    return datetime.now(timezone.utc).isoformat()


def validate_event(e: dict):
    """
    Returns (is_valid: bool, error_reason: str | None)
    """
    if not e.get("icao24"):
        return False, "missing_icao24"
    if not e.get("event_time"):
        return False, "missing_event_time"
    if e.get("latitude") is None or e.get("longitude") is None:
        return False, "missing_lat_lon"
    if e.get("velocity") is None:
        return False, "missing_velocity"
    if not e.get("event_id"):
        return False, "missing_event_id"
    return True, None


def main():
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "processing_group_v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([RAW_TOPIC])

    producer = Producer({"bootstrap.servers": BOOTSTRAP})

    print("Processing consumer started.")
    print(f"RAW → {RAW_TOPIC}")
    print(f"VALID → {PROCESSED_TOPIC}")
    print(f"INVALID → {DLQ_TOPIC}")

    routed = 0
    valid_count = 0
    invalid_count = 0
    start_ts = time.time()
    last_log = time.time()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if time.time() - last_log > 15:
                    elapsed = max(1, int(time.time() - start_ts))
                    rps = routed / elapsed
                    dlq_rate = (invalid_count / max(1, routed)) * 100
                    print(
                        f"[{iso_utc_now()}] routed={routed} valid={valid_count} invalid={invalid_count} "
                        f"rps={rps:.2f} dlq_rate={dlq_rate:.2f}%"
                    )
                    last_log = time.time()
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            raw_value = msg.value().decode("utf-8")
            event = json.loads(raw_value)

            is_valid, err = validate_event(event)

            # enrich with validation metadata
            event["validation_status"] = "VALID" if is_valid else "INVALID"
            event["validation_error"] = err
            event["processed_ts"] = iso_utc_now()

            out_topic = PROCESSED_TOPIC if is_valid else DLQ_TOPIC
            key = (event.get("icao24") or "unknown").encode("utf-8")

            try:
                producer.produce(
                    out_topic,
                    key=key,
                    value=json.dumps(event).encode("utf-8"),
                )
                producer.poll(0)
                consumer.commit(message=msg)
                routed += 1
                if is_valid:
                    valid_count += 1
                else:
                    invalid_count += 1
            except Exception as e:
                print("Routing failed:", str(e))
                time.sleep(1)

    finally:
        try:
            producer.flush(10)
        except Exception:
            pass
        consumer.close()


if __name__ == "__main__":
    main()
