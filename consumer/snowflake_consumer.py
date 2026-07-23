import os
import json
import time
from datetime import datetime, timezone

from dotenv import load_dotenv
from confluent_kafka import Consumer
import snowflake.connector
from snowflake.connector.errors import InterfaceError


def iso_utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_config():
    load_dotenv("config/snowflake.env")

    required = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_WAREHOUSE",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_SCHEMA",
        "SNOWFLAKE_TABLE",
        "SNOWFLAKE_ROLE",
    ]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        raise RuntimeError(f"Missing env vars in config/snowflake.env: {missing}")

    return {k: os.getenv(k) for k in required}


def connect_snowflake(cfg: dict):
    # IMPORTANT: account is your locator (WW19713)
    account = (cfg.get("SNOWFLAKE_ACCOUNT") or "").strip()
    try:
        conn = snowflake.connector.connect(
            account=account,
            user=cfg["SNOWFLAKE_USER"],
            password=cfg["SNOWFLAKE_PASSWORD"],
            role=cfg["SNOWFLAKE_ROLE"],
            warehouse=cfg["SNOWFLAKE_WAREHOUSE"],
            database=cfg["SNOWFLAKE_DATABASE"],
            schema=cfg["SNOWFLAKE_SCHEMA"],
        )
        return conn
    except InterfaceError as e:
        msg = str(e)
        # Common Windows dev issue: wrong account identifier -> connector hits a non-existent hostname and gets 404.
        if "404 Not Found" in msg and "login-request" in msg:
            raise RuntimeError(
                "Snowflake returned 404 on login. This almost always means SNOWFLAKE_ACCOUNT is wrong "
                "(often missing region/cloud).\n\n"
                f"Current SNOWFLAKE_ACCOUNT={account!r}\n"
                "Expected formats:\n"
                "- account locator + region + cloud, e.g. 'ww19713.ap-south-1.aws'\n"
                "- or the full account identifier you can copy from Snowsight (Admin → Accounts).\n\n"
                "Fix: update config/snowflake.env SNOWFLAKE_ACCOUNT to your real account identifier "
                "and re-run the consumer."
            ) from e
        raise


def insert_event(cur, table_fq: str, event: dict, raw_json: str):
    sql = f"""
    INSERT INTO {table_fq} (
      EVENT_TIME, INGEST_TS, PROCESSED_TS, SOURCE,
      ICAO24, CALLSIGN, ORIGIN_COUNTRY,
      TIME_POSITION, LAST_CONTACT,
      LONGITUDE, LATITUDE,
      BARO_ALTITUDE, ON_GROUND,
      VELOCITY, TRUE_TRACK, VERTICAL_RATE,
      GEO_ALTITUDE, SQUAWK, POSITION_SOURCE,
      EVENT_ID,
      VALIDATION_STATUS, VALIDATION_ERROR,
      RAW_PAYLOAD
    )
    SELECT
      %s, TO_TIMESTAMP_TZ(%s), TO_TIMESTAMP_TZ(%s), %s,
      %s, %s, %s,
      %s, %s,
      %s, %s,
      %s, %s,
      %s, %s, %s,
      %s, %s, %s,
      %s,
      %s, %s,
      PARSE_JSON(%s)
    """
    cur.execute(
        sql,
        (
            event.get("event_time"),
            event.get("ingest_ts"),
            event.get("processed_ts"),
            event.get("source"),
            event.get("icao24"),
            event.get("callsign"),
            event.get("origin_country"),
            event.get("time_position"),
            event.get("last_contact"),
            event.get("longitude"),
            event.get("latitude"),
            event.get("baro_altitude"),
            event.get("on_ground"),
            event.get("velocity"),
            event.get("true_track"),
            event.get("vertical_rate"),
            event.get("geo_altitude"),
            event.get("squawk"),
            event.get("position_source"),
            event.get("event_id"),
            event.get("validation_status"),
            event.get("validation_error"),
            raw_json,
        ),
    )

def main():
    # ---- Load configs
    cfg = load_config()
    table_fq = f'{cfg["SNOWFLAKE_DATABASE"]}.{cfg["SNOWFLAKE_SCHEMA"]}.{cfg["SNOWFLAKE_TABLE"]}'

    # ---- Kafka consumer (manual commit for reliability)
    c = Consumer(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": "snowflake_sink_group",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    topic = "flight_processed_events"
    c.subscribe([topic])

    # ---- Snowflake connection
    sf_conn = connect_snowflake(cfg)
    sf_cur = sf_conn.cursor()

    print(f"Consumer started. topic={topic} → table={table_fq}")
    print("Now listening for Kafka messages...")

    inserted = 0
    last_log = time.time()

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                # periodic heartbeat log
                if time.time() - last_log > 15:
                    print(f"[{iso_utc_now()}] heartbeat inserted={inserted}")
                    last_log = time.time()
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            raw = msg.value().decode("utf-8")
            event = json.loads(raw)

            try:
                insert_event(sf_cur, table_fq, event, raw)
                sf_conn.commit()

                # Commit Kafka offset ONLY after Snowflake commit succeeds
                c.commit(message=msg)
                inserted += 1

                if inserted % 500 == 0:
                    print(f"[{iso_utc_now()}] inserted={inserted}")

            except Exception as e:
                # If insert fails, do NOT commit Kafka offset -> message can be replayed
                sf_conn.rollback()
                print("Snowflake insert failed:", str(e))
                print("Sample event_id:", event.get("event_id"))
                time.sleep(2)

    finally:
        try:
            sf_cur.close()
            sf_conn.close()
        except Exception:
            pass
        c.close()


if __name__ == "__main__":
    main()

