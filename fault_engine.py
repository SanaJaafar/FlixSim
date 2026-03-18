#!/usr/bin/env python3
"""
fault_engine.py — FluxTrain Simulation: Server-side fault detection

Subscribes to all train topics via mTLS and applies two kinds of rules:
  1. Explicit fault codes  — raised by the train itself
  2. Telemetry thresholds — server-side checks (speed, voltage, temp)

Alerts include a per-rule cooldown to suppress alert storms.
All events are printed to stdout with timestamps.

Run:  python fault_engine.py
"""

import json
import ssl
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Tuple

import paho.mqtt.client as mqtt

# ── Configuration ─────────────────────────────────────────────────────────────

BROKER_HOST = "localhost"
BROKER_PORT  = 8883
CA_CERT      = "certs/ca.crt"
CLIENT_CERT  = "certs/fault_engine.crt"
CLIENT_KEY   = "certs/fault_engine.key"
CLIENT_ID    = "fault_engine"

SUBSCRIBE_TOPIC = "fluxtrain/#"

# Telemetry threshold rules: (field, operator, threshold, label, severity)
# operator: ">" or "<"
THRESHOLD_RULES = [
    ("speed_kmh", ">", 225,   "OVERSPEED",          "critical"),
    ("speed_kmh", "<", 0.1,   "STALLED",             "warning"),
    ("voltage_v", ">", 1600,  "OVERVOLTAGE",         "critical"),
    ("voltage_v", "<", 1300,  "UNDERVOLTAGE",        "critical"),
    ("temp_c",    ">", 80,    "ENGINE_TEMP_HIGH",    "critical"),
    ("temp_c",    "<", -10,   "TEMP_SENSOR_ANOMALY", "warning"),
]

COOLDOWN_SECONDS = 30   # minimum gap between repeat alerts for the same rule+train


# ── State ─────────────────────────────────────────────────────────────────────

# Maps (train_id, rule_key) → epoch time of last alert
_last_alert: Dict[Tuple[str, str], float] = {}
_alert_count: int = 0
_message_count: int = 0


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def _severity_label(severity: str) -> str:
    return {
        "critical": "🔴 CRITICAL",
        "warning":  "🟡 WARNING ",
        "info":     "🔵 INFO    ",
    }.get(severity, severity.upper())


def _fire_alert(train_id: str, rule_key: str, message: str, severity: str):
    global _alert_count
    key = (train_id, rule_key)
    now = time.time()
    if now - _last_alert.get(key, 0) < COOLDOWN_SECONDS:
        return  # still in cooldown
    _last_alert[key] = now
    _alert_count += 1
    print(f"[{_now()}] {_severity_label(severity)} [{train_id}] {message}")


# ── Message handlers ──────────────────────────────────────────────────────────

def _handle_fault(train_id: str, payload: dict):
    code     = payload.get("fault_code", "UNKNOWN")
    name     = payload.get("fault_name", "")
    severity = payload.get("severity", "warning")
    _fire_alert(train_id, f"fault:{code}", f"{code} — {name}", severity)


def _handle_telemetry(train_id: str, payload: dict):
    for field_name, op, threshold, label, severity in THRESHOLD_RULES:
        value = payload.get(field_name)
        if value is None:
            continue
        triggered = (op == ">" and value > threshold) or (op == "<" and value < threshold)
        if triggered:
            _fire_alert(
                train_id,
                f"threshold:{label}",
                f"{label}: {field_name}={value} (threshold {op}{threshold})",
                severity,
            )


# ── MQTT callbacks ────────────────────────────────────────────────────────────

def on_connect(client, userdata, connect_flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"[{_now()}] ✗ Connection failed: {reason_code}")
    else:
        print(f"[{_now()}] ✓ fault_engine connected to broker")
        client.subscribe(SUBSCRIBE_TOPIC, qos=1)
        print(f"[{_now()}] Subscribed to: {SUBSCRIBE_TOPIC}")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    if reason_code != 0:
        print(f"[{_now()}] ✗ Unexpected disconnect ({reason_code}) — will reconnect")


def on_message(client, userdata, msg):
    global _message_count
    _message_count += 1

    try:
        payload = json.loads(msg.payload.decode())
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        print(f"[{_now()}] ✗ Bad payload on {msg.topic}: {exc}")
        return

    # Topic structure: fluxtrain/{train_id}/{message_type}
    parts = msg.topic.split("/")
    if len(parts) < 3:
        return

    train_id     = parts[1]
    message_type = parts[2]

    if message_type == "fault":
        _handle_fault(train_id, payload)
    elif message_type == "telemetry":
        _handle_telemetry(train_id, payload)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        protocol=mqtt.MQTTv311,
    )

    # mTLS
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    context.load_verify_locations(CA_CERT)
    context.load_cert_chain(certfile=CLIENT_CERT, keyfile=CLIENT_KEY)
    context.check_hostname = False
    client.tls_set_context(context)

    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_message    = on_message

    print("FluxTrain Simulation — Fault Engine")
    print(f"Broker: {BROKER_HOST}:{BROKER_PORT}  |  Alert cooldown: {COOLDOWN_SECONDS}s")
    print(f"Threshold rules loaded: {len(THRESHOLD_RULES)}")
    print("-" * 60)

    try:
        client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
    except Exception as exc:
        print(f"✗ Could not connect to broker: {exc}")
        return

    try:
        client.loop_forever(retry_first_connection=True)
    except KeyboardInterrupt:
        print(f"\nShutting down. Messages processed: {_message_count}  Alerts fired: {_alert_count}")
        client.disconnect()


if __name__ == "__main__":
    main()
