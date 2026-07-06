"""
Edge Agent
==========
Runs on the edge computer of each station:
  1) Reads the 20 batteries of the station over Modbus TCP (temperature, charge, online/offline)
  2) Publishes that data over MQTT every few seconds (battery/{id}/data)
  3) Announces its own status (online/offline/restarting/...) over MQTT (battery/{id}/status)
     -> uses a Last-Will (LWT) message so the broker itself announces "offline" if the
        connection drops unexpectedly
  4) Listens on battery/{id}/command from the server and executes these commands:
       - restart        : fully restart the agent
       - charge_all      : start charging all of the station's batteries
       - discharge_all    : start discharging all of the station's batteries
       - idle             : go back to normal behavior (no forced charge/discharge)
       - ota_update       : download a new version from GitHub (raw url), swap it in, and restart
       - rollback         : go back to the previous version (local backup)

Logging
-------
Every agent writes a rotating-free plain log file to ./logs/agent_<station_id>.log
(created automatically) in addition to printing to the console. All failures -
Modbus connection/read/write errors, MQTT connection/publish errors, command
processing errors, OTA/rollback failures, and unhandled exceptions in the main
loop - are logged at WARNING/ERROR level so they can be reviewed later even if
nobody was watching the console at the time.
"""

import os
import json
import time
import signal
import sys
import hashlib
import logging
import threading
from typing import Optional

from pymodbus.client import ModbusTcpClient
import paho.mqtt.client as mqtt

try:
    from stations_config import get_station, NUM_BATTERIES, DATA_PUBLISH_INTERVAL
except ImportError:
    # if the edge runs on a separate machine without the rest of the server files
    def get_station(_id):
        return None
    NUM_BATTERIES = 20
    DATA_PUBLISH_INTERVAL = 3

REGISTERS_PER_BATTERY = 3  # temp, charge, online  (must match station_base.py)
MODE_IDLE = 0
MODE_CHARGE = 1
MODE_DISCHARGE = 2

LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")


def setup_logger(station_id: int, station_name: str) -> logging.Logger:
    """Creates a logger that writes to both the console and a per-station log
    file under ./logs/, so every failure is captured even for unattended agents."""
    os.makedirs(LOG_DIR, exist_ok=True)
    log_file = os.path.join(LOG_DIR, f"agent_{station_id}.log")

    logger = logging.getLogger(f"edge_agent.station_{station_id}")
    logger.setLevel(logging.DEBUG)
    logger.propagate = False

    if not logger.handlers:
        formatter = logging.Formatter(
            fmt=f"%(asctime)s | %(levelname)-8s | station={station_id} ({station_name}) | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

    return logger


# =====================================================
# Configuration, from environment variables
# =====================================================
class Config:
    def __init__(self, station_id: int):
        self.station_id = station_id
        defaults = get_station(station_id) or {}

        # Station settings (env var first, then stations_config default, then final fallback)
        self.station_name = os.getenv(
            f"STATION_{station_id}_NAME", defaults.get("name", f"Station {station_id}")
        )
        self.city = os.getenv(f"STATION_{station_id}_CITY", defaults.get("city", "Unknown"))
        self.modbus_host = os.getenv(f"STATION_{station_id}_HOST", "127.0.0.1")
        self.modbus_port = int(
            os.getenv(f"STATION_{station_id}_PORT", defaults.get("modbus_port", 5020 + station_id))
        )

        # MQTT settings
        self.mqtt_host = os.getenv("MQTT_HOST", "127.0.0.1")
        self.mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
        self.mqtt_client_id = os.getenv("MQTT_CLIENT_ID", f"agent-{station_id}")
        self.mqtt_username = os.getenv("MQTT_USERNAME")
        self.mqtt_password = os.getenv("MQTT_PASSWORD")

        # Number of batteries
        self.num_batteries = int(os.getenv("NUM_BATTERIES", str(NUM_BATTERIES)))
        self.control_addr = self.num_batteries * REGISTERS_PER_BATTERY

        # Data publish interval (seconds)
        self.data_interval = int(os.getenv("DATA_PUBLISH_INTERVAL", str(DATA_PUBLISH_INTERVAL)))

        # For OTA from private GitHub repos (optional)
        self.github_token = os.getenv("GITHUB_TOKEN")


class EdgeAgent:
    def __init__(self, station_id: int):
        self.config = Config(station_id)
        self.station_id = station_id
        self.running = True
        self.logger = setup_logger(station_id, self.config.station_name)

        # MQTT topics
        self.topic_data = f"battery/{station_id}/data"
        self.topic_status = f"battery/{station_id}/status"
        self.topic_command = f"battery/{station_id}/command"

        # Modbus client
        self.modbus_client = ModbusTcpClient(self.config.modbus_host, port=self.config.modbus_port)
        self.modbus_connected = False
        self.modbus_lock = threading.Lock()
        self.current_mode = MODE_IDLE  # last real mode read from the control register

        # MQTT client
        self.mqtt_client = None
        self.mqtt_connected = False

        # Signal handling
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)

    def signal_handler(self, sig, frame):
        self.logger.info(f"🛑 Stopping {self.config.station_name}...")
        self.running = False

    # =====================================================
    # Modbus
    # =====================================================
    def connect_modbus(self) -> bool:
        if not self.modbus_connected:
            if self.modbus_client.connect():
                self.modbus_connected = True
                self.logger.info(f"✅ Modbus connected: {self.config.station_name}")
                return True
            else:
                self.logger.error(
                    f"❌ Modbus connection failed: {self.config.station_name} "
                    f"({self.config.modbus_host}:{self.config.modbus_port})"
                )
                return False
        return True

    def disconnect_modbus(self):
        if self.modbus_connected:
            self.modbus_client.close()
            self.modbus_connected = False

    def read_batteries(self):
        if not self.connect_modbus():
            return None

        try:
            with self.modbus_lock:
                # +1 to also read the control register (actual charge/discharge/idle state)
                result = self.modbus_client.read_holding_registers(
                    0, count=self.config.control_addr + 1, slave=1
                )

            if result.isError():
                self.logger.error(f"❌ Modbus read error: {self.config.station_name} -> {result}")
                self.disconnect_modbus()
                return None

            batteries = []
            for i in range(self.config.num_batteries):
                base = i * REGISTERS_PER_BATTERY
                temp = result.registers[base] / 10.0
                charge = result.registers[base + 1]
                online = bool(result.registers[base + 2])
                batteries.append({
                    'id': i + 1,
                    'temperature': round(temp, 1),
                    'charge': round(charge, 1),
                    'online': online,
                })

            # Control register: 0=idle, 1=charging, 2=discharging
            self.current_mode = result.registers[self.config.control_addr]

            return batteries

        except Exception as e:
            self.logger.error(f"❌ Error reading {self.config.station_name}: {e}", exc_info=True)
            self.disconnect_modbus()
            return None

    def write_mode(self, mode: int) -> bool:
        if not self.connect_modbus():
            return False
        try:
            with self.modbus_lock:
                result = self.modbus_client.write_register(
                    self.config.control_addr, mode, slave=1
                )
            if result.isError():
                self.logger.error(f"❌ Failed to write mode {mode}: {result}")
                return False
            return True
        except Exception as e:
            self.logger.error(f"❌ Error writing mode {mode}: {e}", exc_info=True)
            self.disconnect_modbus()
            return False

    # =====================================================
    # MQTT
    # =====================================================
    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.mqtt_connected = True
            self.logger.info(f"✅ MQTT connected: {self.config.station_name}")
            client.subscribe(self.topic_command, qos=1)
            client.publish(self.topic_status, json.dumps({
                "status": "online",
                "station_id": self.station_id,
                "station_name": self.config.station_name,
                "city": self.config.city,
                "timestamp": time.time(),
            }), qos=1, retain=True)
        else:
            self.logger.error(f"❌ MQTT connection failed: rc={rc} ({self.config.station_name})")

    def on_disconnect(self, client, userdata, rc):
        self.mqtt_connected = False
        if rc != 0:
            self.logger.warning(f"⚠️  MQTT disconnected unexpectedly ({self.config.station_name}), rc={rc}")

    def on_message(self, client, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode())
            command = payload.get('command')

            if command == 'restart':
                self.logger.info(f"🔄 Restart command received for {self.config.station_name}")
                self.restart_agent()
            elif command == 'charge_all':
                self.logger.info(f"🔋 Charge-all command received for {self.config.station_name}")
                self.set_mode(MODE_CHARGE, 'charging')
            elif command == 'discharge_all':
                self.logger.info(f"⚡ Discharge-all command received for {self.config.station_name}")
                self.set_mode(MODE_DISCHARGE, 'discharging')
            elif command == 'idle':
                self.logger.info(f"⏸️  Idle command received for {self.config.station_name}")
                self.set_mode(MODE_IDLE, 'idle')
            elif command == 'ota_update':
                version = payload.get('version')
                url = payload.get('url')
                self.logger.info(f"📦 OTA update received: {version}")
                self.ota_update(url, version, payload.get('sha256'))
            elif command == 'rollback':
                version = payload.get('version')
                self.logger.info(f"⏪ Rollback to {version}")
                self.rollback(version)
            else:
                self.logger.warning(f"⚠️  Unknown command received: {command!r}")

        except Exception as e:
            self.logger.error(f"❌ Error processing MQTT message: {e}", exc_info=True)

    def setup_mqtt(self):
        self.mqtt_client = mqtt.Client(
            client_id=self.config.mqtt_client_id,
            protocol=mqtt.MQTTv311,
        )

        if self.config.mqtt_username and self.config.mqtt_password:
            self.mqtt_client.username_pw_set(
                self.config.mqtt_username,
                self.config.mqtt_password,
            )

        # Last Will: if the agent's connection drops unexpectedly, the broker
        # itself publishes this "offline" message on the agent's behalf (retained)
        self.mqtt_client.will_set(
            self.topic_status,
            payload=json.dumps({
                "status": "offline",
                "station_id": self.station_id,
                "station_name": self.config.station_name,
                "city": self.config.city,
                "timestamp": time.time(),
                "reason": "lwt",
            }),
            qos=1,
            retain=True,
        )

        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_disconnect = self.on_disconnect
        self.mqtt_client.on_message = self.on_message

        try:
            self.mqtt_client.connect(
                self.config.mqtt_host,
                self.config.mqtt_port,
                keepalive=30,
            )
            self.mqtt_client.loop_start()
            return True
        except Exception as e:
            self.logger.error(
                f"❌ MQTT connection error ({self.config.mqtt_host}:{self.config.mqtt_port}): {e}",
                exc_info=True,
            )
            return False

    def publish_data(self, batteries):
        if not batteries:
            return

        online_batteries = [b for b in batteries if b['online']]
        offline_count = len(batteries) - len(online_batteries)

        payload = {
            'station_id': self.station_id,
            'station_name': self.config.station_name,
            'city': self.config.city,
            'timestamp': time.time(),
            'batteries': batteries,
            'online_batteries': len(online_batteries),
            'offline_batteries': offline_count,
            'mode': self.current_mode,
            'avg_charge': round(sum(b['charge'] for b in online_batteries) / len(online_batteries), 1) if online_batteries else 0,
            'avg_temp': round(sum(b['temperature'] for b in online_batteries) / len(online_batteries), 1) if online_batteries else 0,
        }

        result = self.mqtt_client.publish(self.topic_data, json.dumps(payload), qos=0, retain=True)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            self.logger.error(f"❌ Failed to publish data for {self.config.station_name}: rc={result.rc}")
        else:
            self.logger.info(
                f"📤 Published: {self.config.station_name} | {len(online_batteries)}/{len(batteries)} batteries online"
            )

    # =====================================================
    # Commands
    # =====================================================
    def set_mode(self, mode: int, label: str):
        ok = self.write_mode(mode)
        if not ok:
            self.logger.error(f"❌ Failed to set mode '{label}' on {self.config.station_name}")
        self.mqtt_client.publish(self.topic_status, json.dumps({
            "status": "mode_changed" if ok else "mode_change_failed",
            "mode": label,
            "station_id": self.station_id,
            "timestamp": time.time(),
        }), qos=1)

    def restart_agent(self):
        self.logger.info(f"🔄 Restarting {self.config.station_name}...")
        self.mqtt_client.publish(self.topic_status, json.dumps({
            "status": "restarting",
            "station_id": self.station_id,
            "timestamp": time.time(),
        }), qos=1, retain=True)
        self.mqtt_client.loop_stop()
        time.sleep(0.3)

        python = sys.executable
        os.execl(python, python, *sys.argv)

    def ota_update(self, url: str, version: str, expected_sha256: Optional[str] = None):
        if not url or not version:
            self.logger.error("❌ OTA update requires 'url' and 'version'")
            return

        self.logger.info(f"📦 Downloading update from: {url}")
        try:
            import requests
            headers = {}
            # private GitHub repos also need a token for the raw url
            if self.config.github_token and "githubusercontent.com" in url:
                headers["Authorization"] = f"Bearer {self.config.github_token}"

            response = requests.get(url, headers=headers, timeout=30)
            response.raise_for_status()
            content = response.content

            # optional integrity check, if the server sent a sha256
            if expected_sha256:
                actual_sha256 = hashlib.sha256(content).hexdigest()
                if actual_sha256.lower() != expected_sha256.lower():
                    raise ValueError(
                        f"SHA256 mismatch: expected {expected_sha256}, got {actual_sha256}"
                    )

            # make sure the downloaded file is valid Python before swapping it in
            # (prevents bricking the agent)
            compile(content, sys.argv[0], "exec")

            current_file = os.path.abspath(sys.argv[0])
            backup_file = f"{current_file}.backup"
            new_file = f"{current_file}.new"

            with open(new_file, 'wb') as f:
                f.write(content)

            import shutil
            shutil.copy(current_file, backup_file)
            os.replace(new_file, current_file)
            os.chmod(current_file, 0o755)

            self.logger.info(f"✅ Update to {version} successful")

            self.mqtt_client.publish(self.topic_status, json.dumps({
                "status": "updated",
                "version": version,
                "station_id": self.station_id,
                "timestamp": time.time(),
            }), qos=1, retain=True)

            self.restart_agent()

        except Exception as e:
            self.logger.error(f"❌ OTA update failed: {e}", exc_info=True)
            self.mqtt_client.publish(self.topic_status, json.dumps({
                "status": "update_failed",
                "error": str(e),
                "station_id": self.station_id,
                "timestamp": time.time(),
            }), qos=1)

    def rollback(self, version: str):
        try:
            current_file = os.path.abspath(sys.argv[0])
            backup_file = f"{current_file}.backup"

            if not os.path.exists(backup_file):
                self.logger.error("❌ Rollback failed: no backup found")
                self.mqtt_client.publish(self.topic_status, json.dumps({
                    "status": "rollback_failed",
                    "error": "no backup found",
                    "station_id": self.station_id,
                    "timestamp": time.time(),
                }), qos=1)
                return

            import shutil
            shutil.copy(backup_file, current_file)
            os.chmod(current_file, 0o755)

            self.logger.info(f"✅ Rollback to {version} successful")

            self.mqtt_client.publish(self.topic_status, json.dumps({
                "status": "rolled_back",
                "version": version,
                "station_id": self.station_id,
                "timestamp": time.time(),
            }), qos=1, retain=True)

            self.restart_agent()

        except Exception as e:
            self.logger.error(f"❌ Rollback failed: {e}", exc_info=True)

    # =====================================================
    # Main loop
    # =====================================================
    def run(self):
        self.logger.info(f"🚀 Starting Edge Agent: {self.config.station_name}")
        self.logger.info(f"   📍 City: {self.config.city} | Modbus: {self.config.modbus_host}:{self.config.modbus_port}")
        self.logger.info(f"   📡 MQTT: {self.config.mqtt_host}:{self.config.mqtt_port}")
        self.logger.info(f"   🗒️  Log file: {os.path.join(LOG_DIR, f'agent_{self.station_id}.log')}")
        self.logger.info("=" * 50)

        if not self.setup_mqtt():
            self.logger.critical("❌ Failed to setup MQTT. Exiting...")
            return

        while self.running:
            try:
                batteries = self.read_batteries()
                if batteries:
                    self.publish_data(batteries)
                else:
                    self.logger.warning(f"⏳ No data available yet: {self.config.station_name}")

                time.sleep(self.config.data_interval)

            except KeyboardInterrupt:
                break
            except Exception as e:
                self.logger.error(f"❌ Unhandled error in main loop: {e}", exc_info=True)
                time.sleep(5)

        self.mqtt_client.publish(self.topic_status, json.dumps({
            "status": "offline",
            "station_id": self.station_id,
            "timestamp": time.time(),
            "reason": "graceful_shutdown",
        }), qos=1, retain=True)
        time.sleep(0.3)
        self.mqtt_client.loop_stop()
        self.disconnect_modbus()
        self.logger.info(f"🛑 {self.config.station_name} stopped.")


# =====================================================
# Entry point
# =====================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--station-id", type=int, required=True, help="Station ID (1-5)")
    args = parser.parse_args()

    agent = EdgeAgent(station_id=args.station_id)
    agent.run()
