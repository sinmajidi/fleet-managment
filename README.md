# 🔋⚡ Fleet Management — Battery Station Network

> **A simulation + monitoring + remote-control platform for a fleet of industrial battery stations, built on Modbus TCP and MQTT.**

<p>
  <img src="https://img.shields.io/badge/python-3.9%2B-3776AB?logo=python&logoColor=white" alt="python">
  <img src="https://img.shields.io/badge/MQTT-EMQX-orange?logo=mqtt&logoColor=white" alt="mqtt">
  <img src="https://img.shields.io/badge/protocol-Modbus%20TCP-4b8bbe" alt="modbus">
  <img src="https://img.shields.io/badge/backend-FastAPI-009688?logo=fastapi&logoColor=white" alt="fastapi">
  <img src="https://img.shields.io/badge/database-PostgreSQL-4169E1?logo=postgresql&logoColor=white" alt="postgresql">
  <img src="https://img.shields.io/badge/dashboard-Live%20%F0%9F%9F%A2-3ecf8e" alt="dashboard">
</p>

---

## 🧭 What is this?

Imagine you own **5 battery stations**, spread across 3 cities:

| City | Stations | Batteries per station |
|---|---|---|
| 🏙️ Berlin | 2 | 20 |
| 🏙️ Hamburg | 2 | 20 |
| 🏙️ Nürnberg | 1 | 20 |

Each station simulates a real industrial site that exposes per-battery data (temperature, charge %, online/offline) over **Modbus TCP**. An **Edge Agent** sits next to every station, reads that data over Modbus, and forwards it via **MQTT** (EMQX broker) to a **central backend**. The backend persists every reading into **PostgreSQL** (7-day rolling history) and serves a **live web dashboard** that shows everything and lets you, remotely:

- ✅ See which stations/batteries are online or offline
- 🔋 Send charge / discharge / idle commands to a station
- ↻ Remotely restart an Edge Agent
- 📦 OTA-update an Edge Agent from GitHub, with no physical access
- ⏪ Roll back if something goes wrong

Every Edge Agent also keeps its own local log file, so connection drops, read errors, and command failures are never silently lost.

---

## 📐 Architecture

```
🐙 GitHub  ──HTTPS/OTA──┐
                         ▼
🔋 Battery Stations ──Modbus TCP──▶ 🖥️ Edge Agents ──MQTT──▶ 📡 EMQX Broker ──MQTT──▶ ⚙️ Backend (FastAPI) ──REST/JSON──▶ 🖥 Web Dashboard
   (5 stations,              (1 process/station:              (message hub)         (aggregates state,           (live cards,
    20 batteries each)        Modbus↔MQTT bridge)                                    persists to PostgreSQL,      controls, OTA)
                                                                                       serves REST API + UI)
```

A full interactive diagram (with per-layer detail) also lives inside the dashboard itself:
👉 the **🏗️ System Architecture** button at the top of the dashboard, or directly: `http://<backend-host>:8000/architecture`

---

## 📁 Project Structure

These files should sit side by side, in one root folder:

```
project-root/
├── run_project.py               ⭐ run the whole project with one command
├── fleet-management.service     ⭐ systemd unit
├── README.md                    ⭐ this file
│
├── modbus_simulation/             📡 simulator for 5 battery stations (Modbus TCP servers)
│   ├── run_all.py                  ← starts every station + console test readers
│   ├── station_base.py             ← shared logic for each station
│   ├── station_berlin1.py ...      ← one small file per station
│   ├── reader_base.py
│   └── reader_berlin1.py ...
│
└── server/                        ⚙️ the actual production layer
    ├── stations_config.py          ← central registry of the 5 stations (port, city, name)
    ├── edge_agent.py                ← Modbus ↔ MQTT bridge (the core of every edge) + file logging
    ├── run_agents.py                ← launches all 5 Edge Agents together (local testing only)
    ├── backend_server.py            ← FastAPI: MQTT subscriber + PostgreSQL + REST API + dashboard
    ├── logs/                        ← auto-created; one log file per Edge Agent (agent_<id>.log)
    └── .env.example                 ← sample environment variables (MQTT, PostgreSQL, ...)
```

---

## ✅ Prerequisites

- Python **3.9+**
- A running **EMQX** broker (local or on the network) — default port `1883`
- A running **PostgreSQL** server — default port `5432`
- Python packages:

```bash
pip install -r modbus_simulation/requirements.txt
pip install -r server/requirements.txt
```

### Creating the PostgreSQL database and user

```sql
CREATE USER fleet WITH PASSWORD 'fleet';
CREATE DATABASE fleet_management OWNER fleet;
```

The backend creates its own table (`battery_readings`) and indexes automatically on first startup — no migrations to run by hand.

---

## 🚀 Quick Start

### Option 1 — one command brings everything up

```bash
python3 run_project.py
```

This script, in order:
1. Starts `modbus_simulation/run_all.py` (5 Modbus stations)
2. Waits a few seconds for the stations to fully come up
3. Starts `server/run_agents.py` (5 Edge Agents)
4. Starts `server/backend_server.py` (Backend + Dashboard)
5. Warns you if any process exits unexpectedly

`Ctrl+C` shuts everything down cleanly.

Once it's up:
- 📡 Dashboard: **http://127.0.0.1:8000**
- 🏗️ Architecture: **http://127.0.0.1:8000/architecture**

### Option 2 — manual, one terminal per layer (better for debugging)

```bash
# Terminal 1
cd modbus_simulation && python3 run_all.py

# Terminal 2
cd server && python3 run_agents.py

# Terminal 3
cd server && python3 backend_server.py
```

> ⚠️ Order matters: Simulation first, then Agents, then Backend. If Backend or Agents start before the previous layer is ready, you'll just see a few failed-connection log lines until it catches up (built-in retry logic — nothing to worry about).

---

## 🖥️ Running as a Linux service with systemd (production)

To have the whole project come up automatically on boot and restart itself on crash:

```bash
# 1) Move the project to its final location (example)
sudo mkdir -p /opt/fleet-management
sudo cp -r . /opt/fleet-management

# 2) Create a dedicated user (optional but recommended)
sudo useradd -r -s /usr/sbin/nologin fleet
sudo chown -R fleet:fleet /opt/fleet-management

# 3) Create the .env file (MQTT + PostgreSQL credentials)
cp /opt/fleet-management/server/.env.example /opt/fleet-management/server/.env
sudo nano /opt/fleet-management/server/.env

# 4) Install the service
sudo cp /opt/fleet-management/fleet-management.service /etc/systemd/system/
sudo nano /etc/systemd/system/fleet-management.service   # check the path/user

# 5) Enable it
sudo systemctl daemon-reload
sudo systemctl enable --now fleet-management
```

Managing the service:

| Command | Purpose |
|---|---|
| `sudo systemctl status fleet-management` | current status |
| `sudo systemctl restart fleet-management` | restart the whole stack |
| `sudo systemctl stop fleet-management` | stop it |
| `journalctl -u fleet-management -f` | live logs (like tail -f) |

> 💡 If EMQX or PostgreSQL also run on the same server under systemd, uncomment the relevant `After=`/`Wants=` lines in `fleet-management.service` to guarantee correct startup order.

> 🪟 On **Windows** (server/edge), use **NSSM** or **Task Scheduler** to run `run_project.py` as a service instead of systemd.

---

## 🔧 Key Environment Variables

| Variable | Default | Description |
|---|---|---|
| `MQTT_HOST` | `127.0.0.1` | EMQX broker address |
| `MQTT_PORT` | `1883` | MQTT port |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | empty | if your broker requires auth |
| `PG_HOST` | `127.0.0.1` | PostgreSQL host (backend only) |
| `PG_PORT` | `5432` | PostgreSQL port |
| `PG_DB` | `fleet_management` | database name |
| `PG_USER` / `PG_PASSWORD` | `fleet` / `fleet` | database credentials |
| `DB_RETENTION_DAYS` | `7` | how many days of readings to keep |
| `DB_CLEANUP_INTERVAL_SECONDS` | `3600` | how often old readings are purged |
| `STATION_<id>_HOST/PORT` | from `stations_config.py` | override a station's Modbus host/port (when the edge runs on a separate machine) |
| `NUM_BATTERIES` | `20` | batteries per station |
| `DATA_PUBLISH_INTERVAL` | `3` | data publish interval (seconds) |
| `GITHUB_TOKEN` | empty | only needed for OTA from a private GitHub repo |

Full sample: `server/.env.example`

---

## 🗄️ Historical Data (PostgreSQL)

Every battery reading the backend receives over MQTT is written to a `battery_readings` table:

| Column | Type | Description |
|---|---|---|
| `station_id` | integer | which station |
| `station_name`, `city` | text | denormalized for easy querying |
| `battery_id` | integer | 1–20 |
| `temperature` | double precision | °C |
| `charge` | double precision | % |
| `online` | boolean | battery status at the time |
| `mode` | text | `idle` / `charging` / `discharging` |
| `recorded_at` | timestamptz | when the row was inserted |

A background sweep (every `DB_CLEANUP_INTERVAL_SECONDS`, default hourly) deletes any row older than `DB_RETENTION_DAYS` (default **7 days**), so the table stays a fixed-size rolling window automatically — no cron job needed.

If PostgreSQL is unreachable when the backend starts, it logs the error and keeps running in a degraded mode (the live dashboard still works over MQTT; only history stops being written) — it retries connecting on every cleanup cycle.

---

## 📡 MQTT Topics

| Topic | Direction | Payload |
|---|---|---|
| `battery/{id}/data` | Edge → Backend | temperature/charge/status for all 20 batteries + current mode |
| `battery/{id}/status` | Edge → Backend | `online` / `offline` (via Last-Will) / `restarting` / ... |
| `battery/{id}/command` | Backend → Edge | `restart` / `charge_all` / `discharge_all` / `idle` / `ota_update` / `rollback` |

## 🌐 REST API (Backend)

| Endpoint | Method | Description |
|---|---|---|
| `/` | GET | web dashboard |
| `/architecture` | GET | system architecture page |
| `/api/overview` | GET | fleet-wide KPIs (online/offline counts, avg charge/temp) |
| `/api/stations` | GET | full detail for every station + its batteries |
| `/api/stations/{id}/command` | POST | send a command to a station (`restart`, `charge_all`, `ota_update`, ...) |

---

## 🎨 The Dashboard — what you'll see

- A card per station with a live online/offline status (refreshes every 4s)
- A 20-battery grid, color-coded:

  | Color | Meaning |
  |---|---|
  | 🟢 Green | charge above 70% |
  | 🟡 Yellow | charge between 35% and 70% |
  | 🔴 Red | charge below 35% |
  | ⚫ Dark gray | battery offline |

- Click any battery → a detail modal (temperature, charge, status, last update)
- Charge / Discharge / Idle buttons per station
- A ⋮ menu for remote Restart, OTA Update, and Rollback
- A dedicated page to view the full system architecture

---

## 🪵 Edge Agent Logging

Every `edge_agent.py` process automatically creates `server/logs/agent_<station_id>.log` on startup (the folder is created if missing) and writes to it **in addition to** printing to the console. Every failure is logged, including:

- Modbus connection failures and read/write errors
- MQTT connection failures, unexpected disconnects, and publish failures
- Malformed or unknown incoming commands
- OTA download / SHA256 verification / rollback failures
- Any unhandled exception in the main loop

This means that even an unattended Edge Agent running as a background service leaves a clear trail of what went wrong and when — check `tail -f server/logs/agent_1.log` (or the equivalent path on the edge machine) when troubleshooting a specific station.

---

## 🩺 Quick Troubleshooting

**Everything shows offline?**
Make sure you run all 3 layers in the right order: `modbus_simulation` → `server/run_agents.py` → `server/backend_server.py`. If you only run the simulator and the backend and forget the Edge Agents, no data ever gets bridged from Modbus to MQTT.

**MQTT connection refused?**
Confirm EMQX is actually running and port `1883` is reachable; if the broker requires auth, set `MQTT_USERNAME`/`MQTT_PASSWORD` in `.env`.

**PostgreSQL connection refused?**
Confirm PostgreSQL is running and reachable on `PG_HOST:PG_PORT`, and that the `fleet` user/database exist (see the `CREATE USER`/`CREATE DATABASE` commands above). The dashboard keeps working even without a database — only historical storage is affected.

**One specific station always offline?**
Compare that station's Modbus port in `stations_config.py` against the port `modbus_simulation` actually started it on. Also check that station's `server/logs/agent_<id>.log` for the exact Modbus error.

---

## 🗺️ Ideas for future work

- [ ] Authentication on the dashboard and REST API
- [ ] Charge/temperature trend charts, sourced from `battery_readings`
- [ ] Alerting (high temperature, very low charge, prolonged offline)
- [ ] TLS on the MQTT connection
- [ ] User management panel with roles (Operator / Admin)

---

<p align="center">Built with ⚡ for smart fleet-wide battery management.</p>
