#!/usr/bin/env python3
"""
IoT sensor event simulator for Azure Event Hubs.

Uses data/iot_sensor_readings.csv as a template: it learns the devices
(id, type, building, floor) and typical readings from the CSV, then emits
fresh events (new event_id, current timestamp, small random drift) with
one reading per device every --interval seconds.

It can also inject problems on purpose so every failure path can be tested:
  --bad-ratio   corrupted records (null event_id, out-of-range values,
                missing fields, malformed JSON)
  --dup-ratio   duplicate events (same event_id sent again)
  --late-ratio  late events (event_timestamp several minutes in the past)
  --outage-after / --outage-duration   a sensor outage (nothing is sent)

Authentication (no secrets in code):
  1. EVENTHUB_CONNECTION_STR env var (the 'sender' policy connection string), or
  2. Azure Key Vault: set KEY_VAULT_NAME (or --kv-name) and run `az login`.
     The secret 'eventhubs-send-connection1' is read with your own identity.

Examples:
  python iot_event_generator.py --dry-run --max-events 20 --interval 1
  python iot_event_generator.py --devices 50 --interval 15
  python iot_event_generator.py --devices 50 --interval 15 \
      --bad-ratio 0.05 --dup-ratio 0.02 --late-ratio 0.03 \
      --outage-after 300 --outage-duration 180
"""
import argparse
import csv
import heapq
import json
import os
import random
import sys
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

REQUIRED_FIELDS = [
    "event_id", "event_timestamp", "device_id", "device_type", "location", "floor",
    "temperature_c", "humidity_pct", "pressure_hpa", "co2_ppm", "motion_detected",
    "battery_level_pct", "signal_strength_dbm", "alert_triggered",
]


def clamp(value, low, high):
    return max(low, min(high, value))


def num(row, key, default):
    """Read a number from a CSV row, falling back to a default if blank/invalid."""
    try:
        return float(row[key])
    except (KeyError, TypeError, ValueError):
        return default


# --------------------------------------------------------------------------
# Setup helpers
# --------------------------------------------------------------------------
def load_rows(csv_path):
    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        sys.exit(f"No rows found in {csv_path}")
    return rows


def build_devices(rows, count):
    """Devices seen in the CSV, topped up with synthetic ones if more are requested."""
    seen = {}
    for r in rows:
        d = (r.get("device_id") or "").strip()
        if d and d not in seen:
            seen[d] = {
                "device_id": d,
                "device_type": r.get("device_type") or "Temperature Sensor",
                "location": r.get("location") or "Building-A",
                "floor": int(num(r, "floor", 1)),
            }
    devices = list(seen.values())
    types = sorted({r.get("device_type") for r in rows if r.get("device_type")}) or ["Temperature Sensor"]
    locations = sorted({r.get("location") for r in rows if r.get("location")}) or ["Building-A"]
    i = 0
    while len(devices) < count:
        i += 1
        devices.append({
            "device_id": f"SYN-{i:03d}",
            "device_type": types[i % len(types)],
            "location": locations[i % len(locations)],
            "floor": 1 + (i % 5),
        })
    return devices[:count]


def get_connection_string(args):
    conn = os.environ.get("EVENTHUB_CONNECTION_STR")
    if conn:
        return conn
    vault = args.kv_name or os.environ.get("KEY_VAULT_NAME")
    if not vault:
        sys.exit("Set EVENTHUB_CONNECTION_STR, or KEY_VAULT_NAME / --kv-name (and run `az login`).")
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient
    client = SecretClient(vault_url=f"https://{vault}.vault.azure.net",
                          credential=DefaultAzureCredential())
    return client.get_secret(args.secret_name).value


# --------------------------------------------------------------------------
# Event generation
# --------------------------------------------------------------------------
def make_reading(dev, state, by_type, all_rows, args):
    tpl = random.choice(by_type.get(dev["device_type"]) or all_rows)

    # Normal readings stay inside the valid ranges. A small share are "alert"
    # events (high temperature) that are still valid data.
    if random.random() < args.alert_ratio:
        temp = round(random.uniform(36.0, 45.0), 1)
    else:
        temp = round(clamp(num(tpl, "temperature_c", 22.0) + random.gauss(0, 0.5), 12.0, 34.0), 1)

    humidity = round(clamp(num(tpl, "humidity_pct", 45.0) + random.gauss(0, 1.5), 10.0, 95.0), 1)
    pressure = round(clamp(num(tpl, "pressure_hpa", 1013.0) + random.gauss(0, 0.8), 950.0, 1050.0), 1)
    co2 = int(clamp(num(tpl, "co2_ppm", 450) + random.gauss(0, 15), 350, 950))
    signal_dbm = int(clamp(num(tpl, "signal_strength_dbm", -60) + random.gauss(0, 2), -95, -35))

    # Battery drains slowly per device and is "replaced" when nearly empty.
    state["battery"] -= random.uniform(0.0, 0.1)
    if state["battery"] < 3:
        state["battery"] = 100.0
    battery = int(round(state["battery"]))

    motion_chance = 0.3 if dev["device_type"] == "Motion Sensor" else 0.15
    motion = "Yes" if random.random() < motion_chance else "No"
    alert = "Yes" if (temp > 35 or battery < 10) else "No"

    return {
        "event_id": f"EVT-{uuid.uuid4().hex[:12]}",
        "event_timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "device_id": dev["device_id"],
        "device_type": dev["device_type"],
        "location": dev["location"],
        "floor": dev["floor"],
        "temperature_c": temp,
        "humidity_pct": humidity,
        "pressure_hpa": pressure,
        "co2_ppm": co2,
        "motion_detected": motion,
        "battery_level_pct": battery,
        "signal_strength_dbm": signal_dbm,
        "alert_triggered": alert,
    }


def corrupt(event):
    """Return (payload_string, label) for a deliberately bad record."""
    kind = random.choice(["null_event_id", "temp_out_of_range", "co2_out_of_range",
                          "missing_field", "malformed_json"])
    bad = dict(event)
    if kind == "null_event_id":
        bad["event_id"] = None
    elif kind == "temp_out_of_range":
        bad["temperature_c"] = random.choice([-40.0, 85.0, 120.0])
    elif kind == "co2_out_of_range":
        bad["co2_ppm"] = random.randint(1200, 5000)
    elif kind == "missing_field":
        bad.pop(random.choice(["device_id", "temperature_c", "location", "event_timestamp"]))
    elif kind == "malformed_json":
        return '{"event_id": "' + str(event["event_id"]) + '", "temperature_c": ', kind
    return json.dumps(bad), kind


# --------------------------------------------------------------------------
# Main loop
# --------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description="IoT event simulator for Azure Event Hubs")
    p.add_argument("--csv", default="data/iot_sensor_readings.csv")
    p.add_argument("--devices", type=int, default=50)
    p.add_argument("--interval", type=float, default=15.0, help="seconds between readings per device")
    p.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = run until Ctrl+C)")
    p.add_argument("--bad-ratio", type=float, default=0.0)
    p.add_argument("--dup-ratio", type=float, default=0.0)
    p.add_argument("--late-ratio", type=float, default=0.0)
    p.add_argument("--late-minutes", type=float, default=5.0, help="how far in the past late events are")
    p.add_argument("--alert-ratio", type=float, default=0.03, help="share of valid events with high temperature")
    p.add_argument("--outage-after", type=float, default=0.0, help="start a sensor outage after N seconds")
    p.add_argument("--outage-duration", type=float, default=0.0, help="outage length in seconds")
    p.add_argument("--eventhub-name", default="iot-sensor-readings")
    p.add_argument("--kv-name", default=None, help="Key Vault name (without .vault.azure.net)")
    p.add_argument("--secret-name", default="eventhubs-send-connection1")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending them")
    p.add_argument("--seed", type=int, default=None)
    args = p.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    rows = load_rows(args.csv)
    by_type = defaultdict(list)
    for r in rows:
        by_type[r.get("device_type")].append(r)
    devices = build_devices(rows, args.devices)
    state = {d["device_id"]: {"battery": random.uniform(55, 100)} for d in devices}
    print(f"Loaded {len(rows)} template rows, simulating {len(devices)} devices "
          f"every {args.interval:g}s ({len(devices) / args.interval:.1f} events/sec)")

    producer = None
    EventData = None
    if not args.dry_run:
        from azure.eventhub import EventData, EventHubProducerClient
        conn = get_connection_string(args)
        kwargs = {} if "EntityPath=" in conn else {"eventhub_name": args.eventhub_name}
        producer = EventHubProducerClient.from_connection_string(conn, **kwargs)

    def send(payload, device_id):
        if args.dry_run:
            print(payload)
            return
        batch = producer.create_batch(partition_key=device_id)  # same device -> same partition
        batch.add(EventData(payload))
        producer.send_batch(batch)

    # Spread devices across the interval so traffic is smooth, not bursty.
    start = time.monotonic()
    schedule = [(start + random.uniform(0, args.interval), i) for i in range(len(devices))]
    heapq.heapify(schedule)
    recent = deque(maxlen=200)
    stats = defaultdict(int)
    last_report = start
    sent_total = 0

    try:
        while True:
            due, idx = heapq.heappop(schedule)
            delay = due - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            heapq.heappush(schedule, (due + args.interval, idx))

            elapsed = time.monotonic() - start
            in_outage = (args.outage_duration > 0 and
                         args.outage_after <= elapsed < args.outage_after + args.outage_duration)
            if in_outage:
                stats["skipped_outage"] += 1
            else:
                dev = devices[idx]
                event = make_reading(dev, state[dev["device_id"]], by_type, rows, args)

                if random.random() < args.late_ratio:
                    late = datetime.now(timezone.utc) - timedelta(
                        minutes=args.late_minutes + random.uniform(0, 3))
                    event["event_timestamp"] = late.isoformat(timespec="seconds")
                    stats["late"] += 1

                if random.random() < args.bad_ratio:
                    payload, kind = corrupt(event)
                    stats[f"bad_{kind}"] += 1
                else:
                    payload = json.dumps(event)
                    recent.append((payload, dev["device_id"]))
                send(payload, dev["device_id"])
                stats["sent"] += 1
                sent_total += 1

                if recent and random.random() < args.dup_ratio:
                    dup_payload, dup_dev = random.choice(recent)
                    send(dup_payload, dup_dev)
                    stats["duplicate"] += 1

            if args.max_events and sent_total >= args.max_events:
                break
            if time.monotonic() - last_report >= 10:
                print(f"[{int(elapsed)}s] " + ", ".join(f"{k}={v}" for k, v in sorted(stats.items())))
                last_report = time.monotonic()
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        if producer:
            producer.close()
        print("Summary: " + ", ".join(f"{k}={v}" for k, v in sorted(stats.items())))


if __name__ == "__main__":
    main()