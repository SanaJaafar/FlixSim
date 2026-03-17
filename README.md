# FluxTrain Simulation

A local Python simulation of the train-to-backend integration stack for the FlixTrain Tech Stream PO role.

Covers **mTLS authentication**, **MQTT messaging**, **telemetry pipeline**, **fault detection**, **offline buffering**, and a **live ops dashboard**.

```
[train_01] ──┐
[train_02] ──┼──► [Mosquitto broker] ──► [fault_engine.py]
[train_03] ──┘     mTLS + ACLs            threshold rules
                                         ──► [dashboard.py]
                                              live terminal UI
```

## File Layout

```
.
├── gen_certs.sh          # One-time TLS certificate generator
├── mosquitto.conf        # Broker config (TLS, ACL, persistence)
├── mosquitto_acl.conf    # Per-train topic isolation rules
├── train_sim.py          # Train simulator (3 trains, threaded)
├── fault_engine.py       # Server-side fault detection + alerting
├── dashboard.py          # Rich live terminal dashboard
├── requirements.txt
└── certs/                # Created by gen_certs.sh
    ├── ca.crt / ca.key
    ├── broker.crt / broker.key
    └── train_0{1,2,3}.crt/key  fault_engine.crt/key  dashboard.crt/key
```

## Setup

### 1. Install dependencies

```bash
# Python packages
pip install -r requirements.txt

# Mosquitto MQTT broker
brew install mosquitto          # macOS
sudo apt install mosquitto      # Ubuntu/Debian
```

### 2. Generate certificates

```bash
bash gen_certs.sh
```

Creates `certs/` with a root CA, broker server cert, and individual client certs for each train, the fault engine, and the dashboard.  The cert CN is used by Mosquitto as the MQTT username for ACL enforcement.

## Running

Open **three terminals** from the project root.

### Terminal 1 — Broker

```bash
mosquitto -c mosquitto.conf -v
```

Watch for TLS handshakes as trains connect.

### Terminal 2 — Train simulator

```bash
python train_sim.py
```

### Terminal 3 — Fault engine or Dashboard

```bash
python fault_engine.py   # plain text alerts
# OR
python dashboard.py      # live Rich TUI (recommended)
```

## What to observe

| Feature | How to observe |
|---|---|
| **mTLS** | Broker terminal shows each cert CN on connect |
| **Topic isolation** | Edit ACL to remove `train_01` write → publishes silently dropped |
| **Offline buffering** | Watch train_sim for `⚡ drop` then `🔄 Replaying` on reconnect |
| **Fault codes** | Train fires random faults; fault_engine/dashboard logs them |
| **Threshold alerts** | fault_engine catches speed > 225 km/h, over/under voltage, high temp |
| **Cert expiry** | Re-run `gen_certs.sh` with `-days 1` for one train; broker refuses next day |

## Extending

1. **Cert expiry monitor** — read cert files, calculate days-to-expiry, surface in dashboard
2. **VPN layer** — replace direct TCP with a WireGuard tunnel
3. **REST API** — FastAPI endpoint the dashboard queries for historical telemetry
4. **Second CA** — connect with a cert from a different CA; broker rejects it
5. **Compromised train** — train_01 spoofs `train_id=train_02` in payload; transport isolation vs payload validation
