#!/usr/bin/env python3
"""
dashboard.py — FluxTrain Simulation: Live Ops Terminal Dashboard

Subscribes to all train topics via mTLS and renders a live Rich TUI showing:
  • Per-train telemetry (speed, voltage, temp, GPS, last-seen)
  • Connection status (connected / offline / cert-expired)
  • Fault log (most recent N faults, colour-coded by severity)
  • Aggregate stats (messages received, alerts fired, uptime)

Run:  python dashboard.py
"""

import json
import ssl
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional

import paho.mqtt.client as mqtt
from rich import box
from rich.columns import Columns
from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

# ── Configuration ─────────────────────────────────────────────────────────────

BROKER_HOST = "localhost"
BROKER_PORT  = 8883
CA_CERT      = "certs/ca.crt"
CLIENT_CERT  = "certs/dashboard.crt"
CLIENT_KEY   = "certs/dashboard.key"
CLIENT_ID    = "dashboard"

SUBSCRIBE_TOPIC   = "fluxtrain/#"
REFRESH_RATE      = 2          # dashboard redraws per second
MAX_FAULT_LOG     = 20         # faults shown in the fault log panel
STALE_THRESHOLD   = 15         # seconds before a train is shown as "stale"

TRAIN_IDS = ["train_01", "train_02", "train_03"]

# Telemetry thresholds (same as fault_engine, used for visual highlighting)
SPEED_MAX   = 225
VOLTAGE_MIN = 1300
VOLTAGE_MAX = 1600
TEMP_MAX    = 80


# ── State ─────────────────────────────────────────────────────────────────────

@dataclass
class TrainSnapshot:
    train_id:    str
    speed:       Optional[float] = None
    voltage:     Optional[float] = None
    temp:        Optional[float] = None
    lat:         Optional[float] = None
    lon:         Optional[float] = None
    tick:        Optional[int]   = None
    last_seen:   float           = field(default_factory=time.time)
    fault_count: int             = 0


@dataclass
class FaultEntry:
    timestamp: str
    train_id:  str
    code:      str
    name:      str
    severity:  str


# Shared mutable state, protected by a lock
_lock         = threading.Lock()
_trains:      Dict[str, TrainSnapshot] = {t: TrainSnapshot(train_id=t) for t in TRAIN_IDS}
_fault_log:   deque                    = deque(maxlen=MAX_FAULT_LOG)
_msg_count:   int                      = 0
_start_time:  float                    = time.time()
_broker_ok:   bool                     = False


# ── MQTT callbacks ────────────────────────────────────────────────────────────

def on_connect(client, userdata, connect_flags, reason_code, properties):
    global _broker_ok
    if reason_code.is_failure:
        _broker_ok = False
    else:
        _broker_ok = True
        client.subscribe(SUBSCRIBE_TOPIC, qos=1)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    global _broker_ok
    _broker_ok = False


def on_message(client, userdata, msg):
    global _msg_count

    try:
        payload = json.loads(msg.payload.decode())
    except (json.JSONDecodeError, UnicodeDecodeError):
        return

    parts = msg.topic.split("/")
    if len(parts) < 3:
        return

    train_id     = parts[1]
    message_type = parts[2]

    with _lock:
        _msg_count += 1

        if train_id not in _trains:
            _trains[train_id] = TrainSnapshot(train_id=train_id)

        snap = _trains[train_id]
        snap.last_seen = time.time()

        if message_type == "telemetry":
            snap.speed   = payload.get("speed_kmh")
            snap.voltage = payload.get("voltage_v")
            snap.temp    = payload.get("temp_c")
            gps = payload.get("gps", {})
            snap.lat     = gps.get("lat")
            snap.lon     = gps.get("lon")
            snap.tick    = payload.get("tick")

        elif message_type == "fault":
            snap.fault_count += 1
            _fault_log.appendleft(FaultEntry(
                timestamp = datetime.now(timezone.utc).strftime("%H:%M:%S"),
                train_id  = train_id,
                code      = payload.get("fault_code", "???"),
                name      = payload.get("fault_name", ""),
                severity  = payload.get("severity", "warning"),
            ))


# ── Rich rendering ────────────────────────────────────────────────────────────

def _uptime() -> str:
    secs = int(time.time() - _start_time)
    h, rem = divmod(secs, 3600)
    m, s   = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _val(v, fmt=".1f", warn=False, crit=False) -> Text:
    if v is None:
        return Text("—", style="dim")
    txt = Text(f"{v:{fmt}}")
    if crit:
        txt.stylize("bold red")
    elif warn:
        txt.stylize("yellow")
    return txt


def _build_train_table() -> Table:
    table = Table(
        title="Train Telemetry",
        box=box.SIMPLE_HEAD,
        expand=True,
        show_lines=False,
    )
    table.add_column("Train",    style="bold cyan",  width=12)
    table.add_column("Status",   width=12)
    table.add_column("Speed km/h", justify="right",  width=12)
    table.add_column("Voltage V",  justify="right",  width=12)
    table.add_column("Temp °C",    justify="right",  width=10)
    table.add_column("GPS",         width=22)
    table.add_column("Tick",       justify="right",  width=8)
    table.add_column("Faults",     justify="right",  width=8)
    table.add_column("Last seen",  width=10)

    with _lock:
        snaps = list(_trains.values())

    for snap in sorted(snaps, key=lambda s: s.train_id):
        age    = time.time() - snap.last_seen
        stale  = age > STALE_THRESHOLD
        unseen = snap.speed is None

        if unseen:
            status = Text("WAITING", style="dim")
        elif stale:
            status = Text("STALE", style="yellow")
        else:
            status = Text("● LIVE", style="green")

        speed_crit   = snap.speed   is not None and snap.speed   > SPEED_MAX
        volt_crit    = snap.voltage is not None and (snap.voltage > VOLTAGE_MAX or snap.voltage < VOLTAGE_MIN)
        temp_crit    = snap.temp    is not None and snap.temp     > TEMP_MAX

        gps_str = "—"
        if snap.lat is not None and snap.lon is not None:
            gps_str = f"{snap.lat:.4f}, {snap.lon:.4f}"

        last = f"{age:.0f}s ago" if not unseen else "—"

        table.add_row(
            snap.train_id,
            status,
            _val(snap.speed,   ".1f", crit=speed_crit),
            _val(snap.voltage, ".1f", crit=volt_crit),
            _val(snap.temp,    ".1f", crit=temp_crit),
            Text(gps_str, style="dim" if unseen else ""),
            _val(snap.tick,    "d"),
            Text(str(snap.fault_count), style="red" if snap.fault_count > 0 else ""),
            Text(last, style="yellow" if stale else "dim"),
        )

    return table


def _build_fault_table() -> Table:
    table = Table(
        title="Fault Log (most recent first)",
        box=box.SIMPLE_HEAD,
        expand=True,
    )
    table.add_column("Time",     width=10)
    table.add_column("Train",    width=12, style="cyan")
    table.add_column("Code",     width=8)
    table.add_column("Name",     width=28)
    table.add_column("Severity", width=10)

    SEVERITY_STYLE = {"critical": "bold red", "warning": "yellow", "info": "blue"}

    with _lock:
        entries = list(_fault_log)

    if not entries:
        table.add_row("—", "—", "—", "No faults recorded yet", "—")
    else:
        for e in entries:
            style = SEVERITY_STYLE.get(e.severity, "")
            table.add_row(
                e.timestamp,
                e.train_id,
                Text(e.code, style=style),
                e.name,
                Text(e.severity.upper(), style=style),
            )

    return table


def _build_header() -> Panel:
    broker_status = Text("● CONNECTED", style="bold green") if _broker_ok else Text("● DISCONNECTED", style="bold red")
    with _lock:
        mc = _msg_count
    parts = [
        Text(f"FluxTrain Live Ops  ", style="bold white"),
        broker_status,
        Text(f"  |  Uptime: {_uptime()}  |  Messages: {mc}", style="dim"),
    ]
    line = Text()
    for p in parts:
        line.append_text(p)
    return Panel(line, style="bold")


def _build_layout() -> Layout:
    layout = Layout()
    layout.split_column(
        Layout(name="header", size=3),
        Layout(name="trains", size=12),
        Layout(name="faults"),
    )
    layout["header"].update(_build_header())
    layout["trains"].update(Panel(_build_train_table(), border_style="blue"))
    layout["faults"].update(Panel(_build_fault_table(), border_style="yellow"))
    return layout


# ── Entry point ───────────────────────────────────────────────────────────────

def _start_mqtt():
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        protocol=mqtt.MQTTv311,
    )

    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    context.load_verify_locations(CA_CERT)
    context.load_cert_chain(certfile=CLIENT_CERT, keyfile=CLIENT_KEY)
    context.check_hostname = False
    client.tls_set_context(context)

    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_message    = on_message

    try:
        client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
    except Exception as exc:
        print(f"✗ Could not connect to broker: {exc}")
        return

    client.loop_forever(retry_first_connection=True)


def main():
    console = Console()

    # Start MQTT in background thread
    mqtt_thread = threading.Thread(target=_start_mqtt, daemon=True, name="mqtt")
    mqtt_thread.start()

    console.print("[bold]FluxTrain Simulation — Live Dashboard[/bold]")
    console.print(f"Broker: {BROKER_HOST}:{BROKER_PORT}  — connecting …")
    time.sleep(1)

    with Live(
        _build_layout(),
        console=console,
        refresh_per_second=REFRESH_RATE,
        screen=True,
    ) as live:
        try:
            while True:
                live.update(_build_layout())
                time.sleep(1 / REFRESH_RATE)
        except KeyboardInterrupt:
            pass

    console.print("Dashboard closed.")


if __name__ == "__main__":
    main()
