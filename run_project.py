#!/usr/bin/env python3
"""
Fleet Management — Master Runner
=================================
Runs the entire project with one command:
  1) modbus_simulation/run_all.py   -> simulator for 5 battery stations (Modbus TCP)
  2) server/run_agents.py           -> 5 Edge Agents (Modbus -> MQTT bridge)
  3) server/backend_server.py       -> Backend (MQTT -> REST) + web dashboard

This file must sit next to the two folders modbus_simulation and server:

    project-root/
    ├── run_project.py      <- this file
    ├── fleet-management.service
    ├── README.md
    ├── modbus_simulation/
    │   └── run_all.py
    └── server/
        ├── run_agents.py
        ├── backend_server.py
        ├── stations_config.py
        └── .env  (optional - copy it from .env.example)

Manual run:
    python3 run_project.py

Running as a systemd service:
    see README.md or the fleet-management.service file.
"""

import os
import signal
import subprocess
import sys
import time

# ---------------------------------------------------------------------------
# Paths — relative to this file's own location, so it doesn't matter where
# this project is copied to
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SIMULATION_DIR = os.path.join(BASE_DIR, "modbus_simulation")
SERVER_DIR = os.path.join(BASE_DIR, "server")

# Delay (seconds) between bringing up each layer, so the previous one is
# fully ready before the next one depends on it
DELAY_AFTER_SIMULATION = 3
DELAY_AFTER_AGENTS = 2

# If any process exits unexpectedly, stop everything else too?
STOP_ALL_ON_ANY_EXIT = True

PROCESSES = []  # [(name, subprocess.Popen, cwd), ...]
_shutting_down = False


def log(msg: str):
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def start(name: str, cmd: list, cwd: str) -> subprocess.Popen:
    log(f"🚀 Starting {name}  (cwd={cwd})")
    p = subprocess.Popen(cmd, cwd=cwd)
    PROCESSES.append((name, p, cwd))
    return p


def stop_all():
    global _shutting_down
    if _shutting_down:
        return
    _shutting_down = True

    log("🛑 Stopping all processes...")
    for name, p, _ in reversed(PROCESSES):
        if p.poll() is None:
            log(f"  ⏹  {name} (pid {p.pid})")
            try:
                if os.name == "nt":
                    p.terminate()
                else:
                    p.send_signal(signal.SIGTERM)
            except Exception as e:
                log(f"  ⚠️  Could not signal {name}: {e}")

    for name, p, _ in PROCESSES:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            log(f"  ⚠️  {name} did not exit in time, killing...")
            p.kill()

    log("✅ All processes stopped.")


def handle_signal(signum, frame):
    stop_all()
    sys.exit(0)


def preflight_checks():
    problems = []
    if not os.path.isdir(SIMULATION_DIR):
        problems.append(f"modbus_simulation folder not found: {SIMULATION_DIR}")
    elif not os.path.isfile(os.path.join(SIMULATION_DIR, "run_all.py")):
        problems.append("modbus_simulation/run_all.py not found.")

    if not os.path.isdir(SERVER_DIR):
        problems.append(f"server folder not found: {SERVER_DIR}")
    else:
        for f in ("run_agents.py", "backend_server.py", "stations_config.py"):
            if not os.path.isfile(os.path.join(SERVER_DIR, f)):
                problems.append(f"server/{f} not found.")

    if problems:
        log("❌ Prerequisites are not met:")
        for p in problems:
            log(f"   - {p}")
        sys.exit(1)


def main():
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    print("=" * 64)
    print("🔋  FLEET MANAGEMENT — Full Stack Runner")
    print("=" * 64)

    preflight_checks()

    # 1) Modbus simulation (5 battery stations)
    start("Modbus Simulation", [sys.executable, "run_all.py"], SIMULATION_DIR)
    log(f"⏳ Waiting {DELAY_AFTER_SIMULATION}s for Modbus servers to bind...")
    time.sleep(DELAY_AFTER_SIMULATION)

    # 2) Edge Agents (Modbus -> MQTT)
    start("Edge Agents", [sys.executable, "run_agents.py"], SERVER_DIR)
    log(f"⏳ Waiting {DELAY_AFTER_AGENTS}s for agents to connect to MQTT...")
    time.sleep(DELAY_AFTER_AGENTS)

    # 3) Backend Server (MQTT -> REST + Dashboard)
    start("Backend Server", [sys.executable, "backend_server.py"], SERVER_DIR)

    print()
    log("✅ Everything is up and running!")
    log("📡 Dashboard : http://127.0.0.1:8000")
    log("🏗️  Architecture: http://127.0.0.1:8000/architecture")
    log("⏳ Press Ctrl+C to stop everything (or `systemctl stop fleet-management`)")
    print()

    # ---------------------------------------------------------------------
    # Watchdog loop: if any process dies, report it (and, if
    # STOP_ALL_ON_ANY_EXIT is set, shut everything else down too so that
    # systemd can restart the whole service - since a dead edge or backend
    # means the system is incomplete anyway).
    # ---------------------------------------------------------------------
    try:
        while True:
            time.sleep(5)
            for name, p, _ in PROCESSES:
                ret = p.poll()
                if ret is not None:
                    log(f"⚠️  '{name}' exited unexpectedly with code {ret}!")
                    if STOP_ALL_ON_ANY_EXIT:
                        stop_all()
                        sys.exit(1)
    except KeyboardInterrupt:
        handle_signal(signal.SIGINT, None)


if __name__ == "__main__":
    main()
