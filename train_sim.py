#!/usr/bin/env python3
"""
train_sim.py — FluxTrain Simulation: Train-side MQTT publisher

Simulates three trains, each:
  • Authenticating via mTLS (own cert, CN = train ID)
  • Publishing telemetry every TELEMETRY_INTERVAL seconds
  • Randomly firing fault codes (~2% chance per tick)
  • Simulating connectivity drops + offline message buffering
  • Replaying buffered messages on reconnect

Topics published:
  fluxtrain/{train_id}/telemetry   — JSON telemetry payload
  fluxtrain/{train_id}/fault       — JSON fault payload (occasional)

Run:  python train_sim.py
"""

import json
import random
import ssl
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

import paho.mqtt.client as mqtt

# ── Configuration ─────────────────────────────────────────────────────────────

BROKER_HOST = "localhost"
BROKER_PORT = 8883
CA_CERT     = "certs/ca.crt"

TELEMETRY_INTERVAL   = 5      # seconds between telemetry publishes
FAULT_PROBABILITY    = 0.02   # 2% chance of fault per tick
DROP_PROBABILITY     = 0.005  # 0.5% chance of connectivity drop per tick
DROP_DURATION_RANGE  = (5, 20)  # seconds the drop lasts
BUFFER_MAX_MESSAGES  = 500    # max offline messages to buffer per train

TRAIN_IDS = ["train_01", "train_02", "train_03"]

# Fault codes that trains can raise
FAULT_CODES = [
    ("F001", "DOOR_SENSOR_FAIL",      "warning"),
    ("F002", "BRAKE_PRESSURE_LOW",    "critical"),
    ("F003", "ENGINE_OVERHEAT",       "critical"),
    ("F004", "GPS_SIGNAL_LOST",       "warning"),
    ("F005", "PANTOGRAPH_FAULT",      "critical"),
    ("F006", "WHEEL_SLIP_DETECTED",   "warning"),
    ("F007", "HVAC_COMPRESSOR_FAULT", "warning"),
    ("F008", "BATTERY_LOW",           "warning"),
    ("F009", "COMMS_LATENCY_HIGH",    "info"),
    ("F010", "FIRE_SUPPRESSION_TEST", "info"),
]

# Per-train route parameters — gives each simulated train a distinct profile
TRAIN_PROFILES = {
    "train_01": {"base_speed": 160, "base_voltage": 1495, "base_temp": 62, "lat": 48.137, "lon": 11.575},
    "train_02": {"base_speed": 200, "base_voltage": 1505, "base_temp": 58, "lat": 52.520, "lon": 13.405},
    "train_03": {"base_speed": 140, "base_voltage": 1480, "base_temp": 65, "lat": 50.938, "lon": 6.960},
}


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class BufferedMessage:
    topic: str
    payload: str
    qos: int = 1
    timestamp: str = field(default_factory=lambda: _now())


@dataclass
class TrainState:
    train_id: str
    connected: bool = False
    drop_until: float = 0.0          # epoch time when drop ends
    buffer: deque = field(default_factory=lambda: deque(maxlen=BUFFER_MAX_MESSAGES))
    client: Optional[mqtt.Client] = None
    tick: int = 0


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _telemetry(state: TrainState) -> dict:
    p = TRAIN_PROFILES[state.train_id]
    # Gentle random walk around profile baselines
    speed   = max(0, p["base_speed"]   + random.gauss(0, 8))
    voltage = max(0, p["base_voltage"] + random.gauss(0, 15))
    temp    = p["base_temp"] + random.gauss(0, 2)
    lat     = p["lat"] + random.gauss(0, 0.005)
    lon     = p["lon"] + random.gauss(0, 0.005)
    return {
        "train_id":  state.train_id,
        "timestamp": _now(),
        "tick":      state.tick,
        "gps":       {"lat": round(lat, 6), "lon": round(lon, 6)},
        "speed_kmh": round(speed, 1),
        "voltage_v": round(voltage, 1),
        "temp_c":    round(temp, 1),
    }


def _fault(state: TrainState) -> dict:
    code, name, severity = random.choice(FAULT_CODES)
    return {
        "train_id":   state.train_id,
        "timestamp":  _now(),
        "fault_code": code,
        "fault_name": name,
        "severity":   severity,
    }


def _make_client(train_id: str) -> mqtt.Client:
    client = mqtt.Client(client_id=train_id, protocol=mqtt.MQTTv311)

    # mTLS — each train uses its own cert
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    context.load_verify_locations(CA_CERT)
    context.load_cert_chain(
        certfile=f"certs/{train_id}.crt",
        keyfile=f"certs/{train_id}.key",
    )
    context.check_hostname = False
    client.tls_set_context(context)
    return client


# ── MQTT callbacks ────────────────────────────────────────────────────────────

def _make_callbacks(state: TrainState):
    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            state.connected = True
            print(f"[{state.train_id}] ✓ Connected (mTLS handshake OK)")
            _replay_buffer(state)
        else:
            reason = {
                1: "wrong protocol version",
                2: "identifier rejected",
                3: "server unavailable",
                4: "bad credentials",
                5: "not authorised",
            }.get(rc, f"rc={rc}")
            print(f"[{state.train_id}] ✗ Connection refused: {reason}")

    def on_disconnect(client, userdata, rc):
        state.connected = False
        if rc == 0:
            print(f"[{state.train_id}] Disconnected cleanly")
        else:
            print(f"[{state.train_id}] ✗ Unexpected disconnect (rc={rc}) — buffering enabled")

    def on_publish(client, userdata, mid):
        pass  # quiet — we log above

    client = state.client
    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish    = on_publish


def _replay_buffer(state: TrainState):
    if not state.buffer:
        return
    count = len(state.buffer)
    print(f"[{state.train_id}] 🔄 Replaying {count} buffered message(s)")
    while state.buffer:
        msg = state.buffer.popleft()
        state.client.publish(msg.topic, msg.payload, qos=msg.qos)


# ── Train loop ────────────────────────────────────────────────────────────────

def _publish_or_buffer(state: TrainState, topic: str, payload: str, label: str):
    if state.connected:
        state.client.publish(topic, payload, qos=1)
        print(f"[{state.train_id}] → {label}")
    else:
        if len(state.buffer) < BUFFER_MAX_MESSAGES:
            state.buffer.append(BufferedMessage(topic=topic, payload=payload))
            print(f"[{state.train_id}] 📦 Buffered {label} (buffer size: {len(state.buffer)})")
        else:
            print(f"[{state.train_id}] ⚠ Buffer full — dropping {label}")


def _run_train(train_id: str):
    state = TrainState(train_id=train_id)
    state.client = _make_client(train_id)
    _make_callbacks(state)

    print(f"[{train_id}] Connecting to {BROKER_HOST}:{BROKER_PORT} …")
    try:
        state.client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
    except Exception as exc:
        print(f"[{train_id}] ✗ Could not reach broker: {exc}")
        return

    state.client.loop_start()

    while True:
        now = time.time()
        state.tick += 1

        # ── Simulate connectivity drop ────────────────────────────────────────
        if now < state.drop_until:
            remaining = state.drop_until - now
            print(f"[{train_id}] ⚡ Offline (reconnecting in {remaining:.0f}s)")
        elif state.connected and random.random() < DROP_PROBABILITY:
            duration = random.uniform(*DROP_DURATION_RANGE)
            state.drop_until = now + duration
            print(f"[{train_id}] ⚡ Simulating connectivity drop for {duration:.0f}s")
            state.client.disconnect()
            state.connected = False
        elif not state.connected and now >= state.drop_until:
            # Drop window has passed — attempt reconnect
            print(f"[{train_id}] 🔌 Attempting reconnect …")
            try:
                state.client.reconnect()
            except Exception as exc:
                print(f"[{train_id}] ✗ Reconnect failed: {exc}")

        # ── Telemetry ─────────────────────────────────────────────────────────
        payload = json.dumps(_telemetry(state))
        topic   = f"fluxtrain/{train_id}/telemetry"
        _publish_or_buffer(state, topic, payload, "telemetry")

        # ── Fault (probabilistic) ─────────────────────────────────────────────
        if random.random() < FAULT_PROBABILITY:
            fault_payload = json.dumps(_fault(state))
            fault_topic   = f"fluxtrain/{train_id}/fault"
            _publish_or_buffer(state, fault_topic, fault_payload, "⚠️  fault")

        time.sleep(TELEMETRY_INTERVAL)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    print("FluxTrain Simulation — Train Simulator")
    print(f"Broker: {BROKER_HOST}:{BROKER_PORT}  |  Trains: {', '.join(TRAIN_IDS)}")
    print("-" * 60)

    threads = []
    for train_id in TRAIN_IDS:
        t = threading.Thread(target=_run_train, args=(train_id,), daemon=True, name=train_id)
        t.start()
        threads.append(t)
        time.sleep(0.5)  # stagger connections slightly

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nShutting down train simulator …")


if __name__ == "__main__":
    main()
