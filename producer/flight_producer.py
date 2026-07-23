import json
import time
import pathlib
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer


KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "flight_raw_events"


def to_iso_utc(ts: float | None = None) -> str:
    dt = datetime.fromtimestamp(ts or time.time(), tz=timezone.utc)
    return dt.isoformat()


# OpenSky states[] index mapping (len = 17)
# Reference fields we keep for MVP:
# 0 icao24, 1 callsign, 2 origin_country, 3 time_position, 4 last_contact,
# 5 lon, 6 lat, 7 baro_alt, 8 on_ground, 9 velocity, 10 true_track,
# 11 vertical_rate, 13 geo_altitude, 14 squawk, 16 position_source
def map_state(snapshot_time: int, s: list) -> dict:
    icao24 = (s[0] or "").strip()
    callsign = (s[1] or "").strip() if len(s) > 1 else ""

    return {
        "event_time": snapshot_time,            # snapshot time from OpenSky payload
        "ingest_ts": to_iso_utc(),              # when we ingested
        "source": "opensky_states_all",

        "icao24": icao24,
        "callsign": callsign,
        "origin_country": s[2],

        "time_position": s[3],
        "last_contact": s[4],

        "longitude": s[5],
        "latitude": s[6],

        "baro_altitude": s[7],
        "on_ground": s[8],

        "velocity": s[9],
        "true_track": s[10],
        "vertical_rate": s[11],

        "geo_altitude": s[13],
        "squawk": s[14],
        "position_source": s[16],

        # Helpful for dedupe/replay (simple deterministic id):
        "event_id": f"{icao24}_{snapshot_time}",
    }


def delivery_report(err, msg):
    if err is not None:
        print(f"DELIVERY_FAILED: {err}")
    # else: uncomment for verbose success logs
    # print(f"DELIVERED: {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


def fetch_states() -> dict:
    # MVP uses anonymous call (works for learning, may be rate-limited).
    # We can switch to OAuth later once you confirm token endpoint details.
    url = "https://opensky-network.org/api/states/all"
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    return r.json()


def main():
    p = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "enable.idempotence": True,
    "acks": "all",
    "retries": 10,
    "linger.ms": 50
})

    poll_seconds = 15  # safe polling for free usage
    print(f"Producer started. Topic={TOPIC}, bootstrap={KAFKA_BOOTSTRAP}, poll={poll_seconds}s")

    while True:
        try:
            payload = fetch_states()
            snapshot_time = payload.get("time")
            states = payload.get("states") or []
            sent = 0

            for s in states:
                if not s or len(s) < 17:
                    continue

                event = map_state(snapshot_time, s)
                key = event["icao24"]  # partition key

                if not key:
                    continue

                p.produce(
                    TOPIC,
                    key=key.encode("utf-8"),
                    value=json.dumps(event).encode("utf-8"),
                    callback=delivery_report,
                )
                sent += 1

                # Let producer serve delivery callbacks
                p.poll(0)

            p.flush(10)
            print(f"[{to_iso_utc()}] snapshot_time={snapshot_time} states={len(states)} sent={sent}")

        except Exception as e:
            print("ERROR:", str(e))

        time.sleep(poll_seconds)


if __name__ == "__main__":
    main()
