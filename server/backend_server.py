"""
Fleet Management - Backend Server
==================================
FastAPI + MQTT: pulls data for every station from the broker (EMQX), computes
the online/offline status of each station and each battery, persists every
reading into PostgreSQL (7-day rolling retention), and serves a web dashboard
(Fleet Management) + REST API for sending commands (restart / charge /
discharge / OTA / rollback) to every Edge Agent.

Run:
    python backend_server.py
    -> http://127.0.0.1:8000
"""

import os
import json
import time
import threading
import logging
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import uvicorn
import paho.mqtt.client as mqtt
import psycopg2
import psycopg2.extras

from stations_config import STATIONS, NUM_BATTERIES, STATION_OFFLINE_THRESHOLD

MODE_NAMES = {0: "idle", 1: "charging", 2: "discharging"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("fleet-backend")


# =====================================================
# Database layer (PostgreSQL) - 7-day rolling history
# =====================================================
class Database:
    """
    Stores every battery reading received over MQTT into PostgreSQL and keeps
    only the last `retention_days` days of history, deleting anything older
    on a periodic background sweep.
    """

    def __init__(self):
        self.host = os.getenv("PG_HOST", "127.0.0.1")
        self.port = int(os.getenv("PG_PORT", "5432"))
        self.dbname = os.getenv("PG_DB", "fleet_management")
        self.user = os.getenv("PG_USER", "fleet")
        self.password = os.getenv("PG_PASSWORD", "fleet")
        self.retention_days = int(os.getenv("DB_RETENTION_DAYS", "7"))
        self.cleanup_interval_seconds = int(os.getenv("DB_CLEANUP_INTERVAL_SECONDS", "3600"))

        self.lock = threading.Lock()
        self.conn = None

        self.connect()
        if self.conn:
            self.init_schema()

        cleanup_thread = threading.Thread(target=self._cleanup_loop, daemon=True)
        cleanup_thread.start()

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                dbname=self.dbname,
                user=self.user,
                password=self.password,
            )
            self.conn.autocommit = True
            logger.info(f"✅ PostgreSQL connected: {self.host}:{self.port}/{self.dbname}")
        except Exception as e:
            logger.error(f"❌ PostgreSQL connection error: {e}")
            self.conn = None

    def init_schema(self):
        try:
            with self.conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS battery_readings (
                        id            BIGSERIAL PRIMARY KEY,
                        station_id    INTEGER NOT NULL,
                        station_name  TEXT,
                        city          TEXT,
                        battery_id    INTEGER NOT NULL,
                        temperature   DOUBLE PRECISION,
                        charge        DOUBLE PRECISION,
                        online        BOOLEAN,
                        mode          TEXT,
                        recorded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
                    );
                """)
                cur.execute("""
                    CREATE INDEX IF NOT EXISTS idx_battery_readings_recorded_at
                    ON battery_readings (recorded_at);
                """)
                cur.execute("""
                    CREATE INDEX IF NOT EXISTS idx_battery_readings_station_time
                    ON battery_readings (station_id, recorded_at);
                """)
            logger.info("✅ Database schema ready (battery_readings)")
        except Exception as e:
            logger.error(f"❌ Failed to initialize database schema: {e}")

    def insert_readings(self, station_id: int, station_name: str, city: str, mode: int, batteries: list):
        """Inserts one row per battery for a single data message (bulk insert)."""
        if not self.conn or not batteries:
            return
        try:
            rows = [
                (
                    station_id, station_name, city, b.get("id"),
                    b.get("temperature"), b.get("charge"), b.get("online"),
                    MODE_NAMES.get(mode, "idle"),
                )
                for b in batteries
            ]
            with self.lock:
                with self.conn.cursor() as cur:
                    psycopg2.extras.execute_values(
                        cur,
                        """
                        INSERT INTO battery_readings
                            (station_id, station_name, city, battery_id, temperature, charge, online, mode)
                        VALUES %s
                        """,
                        rows,
                    )
        except Exception as e:
            logger.error(f"❌ Failed to insert battery readings for station {station_id}: {e}")
            self._reconnect()

    def _reconnect(self):
        try:
            if self.conn:
                self.conn.close()
        except Exception:
            pass
        self.connect()
        if self.conn:
            self.init_schema()

    def cleanup_old_data(self):
        if not self.conn:
            return
        try:
            with self.lock:
                with self.conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM battery_readings WHERE recorded_at < now() - (%s || ' days')::interval",
                        (self.retention_days,),
                    )
                    deleted = cur.rowcount
            if deleted:
                logger.info(f"🧹 Deleted {deleted} readings older than {self.retention_days} days")
        except Exception as e:
            logger.error(f"❌ Failed to clean up old readings: {e}")

    def _cleanup_loop(self):
        while True:
            time.sleep(self.cleanup_interval_seconds)
            if not self.conn:
                logger.warning("⚠️  No database connection, attempting to reconnect...")
                self._reconnect()
            self.cleanup_old_data()


# =====================================================
# Request models
# =====================================================
class CommandRequest(BaseModel):
    command: str  # restart | charge_all | discharge_all | idle | ota_update | rollback
    version: Optional[str] = None
    url: Optional[str] = None
    sha256: Optional[str] = None


# =====================================================
# Backend class
# =====================================================
class BatteryBackend:
    def __init__(self):
        # MQTT settings from environment variables
        self.mqtt_host = os.getenv("MQTT_HOST", "127.0.0.1")
        self.mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
        self.mqtt_username = os.getenv("MQTT_USERNAME")
        self.mqtt_password = os.getenv("MQTT_PASSWORD")

        self.lock = threading.Lock()

        # Persistent history (PostgreSQL, 7-day rolling retention)
        self.db = Database()

        # Static station registry (all 5 stations are always shown in the
        # dashboard, even before the first piece of data arrives)
        self.registry: Dict[int, dict] = {s["id"]: s for s in STATIONS}

        # Latest data received from each station
        self.station_data: Dict[int, dict] = {}
        self.last_data_time: Dict[int, float] = {}

        # Latest announced status of each station (online/offline/restarting/updated/...)
        self.station_status: Dict[int, dict] = {}

        self.mqtt_client = mqtt.Client(client_id="fleet-backend-server")
        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_message = self.on_message
        self.mqtt_client.on_disconnect = self.on_disconnect

        if self.mqtt_username and self.mqtt_password:
            self.mqtt_client.username_pw_set(self.mqtt_username, self.mqtt_password)

        self.connect_mqtt()

    def connect_mqtt(self):
        try:
            self.mqtt_client.connect(self.mqtt_host, self.mqtt_port, keepalive=30)
            self.mqtt_client.loop_start()
            logger.info(f"✅ MQTT connecting to {self.mqtt_host}:{self.mqtt_port} ...")
            return True
        except Exception as e:
            logger.error(f"❌ MQTT connection error: {e}")
            return False

    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("✅ MQTT connected to broker (EMQX)")
            client.subscribe("battery/+/data", qos=0)
            client.subscribe("battery/+/status", qos=1)
        else:
            logger.error(f"❌ MQTT connection failed: rc={rc}")

    def on_disconnect(self, client, userdata, rc):
        logger.warning(f"⚠️  MQTT disconnected from broker, rc={rc}")

    def on_message(self, client, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode())
            topic_parts = msg.topic.split('/')
            station_id = int(topic_parts[1])
            msg_type = topic_parts[2]

            with self.lock:
                if msg_type == "data":
                    self.station_data[station_id] = payload
                    self.last_data_time[station_id] = time.time()

                elif msg_type == "status":
                    self.station_status[station_id] = payload
                    logger.info(f"📡 Status: {payload.get('status')} - station {station_id}")

            # Persist every battery reading to PostgreSQL (outside the lock,
            # so a slow database write never blocks the MQTT callback thread)
            if msg_type == "data":
                self.db.insert_readings(
                    station_id=station_id,
                    station_name=payload.get("station_name", f"Station {station_id}"),
                    city=payload.get("city", "Unknown"),
                    mode=payload.get("mode", 0),
                    batteries=payload.get("batteries", []),
                )

        except Exception as e:
            logger.error(f"❌ MQTT message handling error: {e}")

    def send_command(self, station_id: int, command: str, **kwargs) -> bool:
        topic = f"battery/{station_id}/command"
        payload = {"command": command, **kwargs}

        result = self.mqtt_client.publish(topic, json.dumps(payload), qos=1)
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            logger.info(f"✅ Command sent: {command} -> station {station_id}")
            return True
        logger.error(f"❌ Command failed: {command} -> station {station_id}")
        return False

    # -----------------------------------------------------
    # Build a complete "view" of a station for the API/dashboard
    # -----------------------------------------------------
    def build_station_view(self, station_id: int) -> dict:
        meta = self.registry.get(station_id, {
            "id": station_id, "name": f"Station {station_id}", "city": "Unknown",
        })

        with self.lock:
            data = self.station_data.get(station_id)
            last_seen = self.last_data_time.get(station_id)
            status = self.station_status.get(station_id, {})

        now = time.time()
        has_data = data is not None
        is_stale = (last_seen is None) or (now - last_seen > STATION_OFFLINE_THRESHOLD)
        reported_offline = status.get("status") in ("offline", "restarting")

        online = has_data and not is_stale and not reported_offline

        batteries = data.get("batteries", []) if data else []
        online_batteries = data.get("online_batteries", 0) if data else 0
        offline_batteries = data.get("offline_batteries", NUM_BATTERIES) if data else NUM_BATTERIES

        return {
            "station_id": station_id,
            "station_name": meta.get("name", f"Station {station_id}"),
            "city": meta.get("city", "Unknown"),
            "online": online,
            "last_seen": last_seen,
            "seconds_since_seen": round(now - last_seen, 1) if last_seen else None,
            "last_status": status.get("status"),
            "batteries": batteries,
            "num_batteries": len(batteries) if batteries else NUM_BATTERIES,
            "online_batteries": online_batteries if online else 0,
            "offline_batteries": offline_batteries if online else (len(batteries) or NUM_BATTERIES),
            "avg_charge": data.get("avg_charge", 0) if (data and online) else 0,
            "avg_temp": data.get("avg_temp", 0) if (data and online) else 0,
            "timestamp": data.get("timestamp") if data else None,
            "mode": MODE_NAMES.get(data.get("mode", 0), "idle") if (data and online) else "idle",
        }

    def get_all_stations(self) -> List[dict]:
        return [self.build_station_view(sid) for sid in self.registry.keys()]

    def get_station(self, station_id: int) -> Optional[dict]:
        if station_id not in self.registry:
            return None
        return self.build_station_view(station_id)

    def get_overview(self) -> dict:
        stations = self.get_all_stations()
        total_stations = len(stations)
        online_stations = sum(1 for s in stations if s["online"])

        total_batteries = sum(s["num_batteries"] for s in stations)
        online_batteries = sum(s["online_batteries"] for s in stations)

        online_list = [s for s in stations if s["online"] and s["batteries"]]
        avg_charge = (
            round(sum(s["avg_charge"] for s in online_list) / len(online_list), 1)
            if online_list else 0
        )
        avg_temp = (
            round(sum(s["avg_temp"] for s in online_list) / len(online_list), 1)
            if online_list else 0
        )

        return {
            "total_stations": total_stations,
            "online_stations": online_stations,
            "offline_stations": total_stations - online_stations,
            "total_batteries": total_batteries,
            "online_batteries": online_batteries,
            "offline_batteries": total_batteries - online_batteries,
            "avg_charge": avg_charge,
            "avg_temp": avg_temp,
        }


# =====================================================
# FastAPI application
# =====================================================
app = FastAPI(title="Fleet Management - Battery Station Network")
backend = BatteryBackend()

VALID_COMMANDS = {"restart", "charge_all", "discharge_all", "idle", "ota_update", "rollback"}


@app.get("/api/overview")
async def api_overview():
    return backend.get_overview()


@app.get("/api/stations")
async def api_get_stations():
    return backend.get_all_stations()


@app.get("/api/stations/{station_id}")
async def api_get_station(station_id: int):
    station = backend.get_station(station_id)
    if not station:
        raise HTTPException(status_code=404, detail="Station not found")
    return station


@app.post("/api/stations/{station_id}/command")
async def api_send_command(station_id: int, command_req: CommandRequest):
    if station_id not in backend.registry:
        raise HTTPException(status_code=404, detail="Station not found")

    if command_req.command not in VALID_COMMANDS:
        raise HTTPException(status_code=400, detail=f"Invalid command. Use one of: {sorted(VALID_COMMANDS)}")

    if command_req.command == "ota_update":
        if not command_req.url or not command_req.version:
            raise HTTPException(status_code=400, detail="url and version required for ota_update")
        backend.send_command(
            station_id, "ota_update",
            url=command_req.url, version=command_req.version, sha256=command_req.sha256,
        )
    elif command_req.command == "rollback":
        if not command_req.version:
            raise HTTPException(status_code=400, detail="version required for rollback")
        backend.send_command(station_id, "rollback", version=command_req.version)
    else:
        backend.send_command(station_id, command_req.command)

    return {"status": "command_sent", "command": command_req.command, "station_id": station_id}


# =====================================================
# Dashboard - Fleet Management
# =====================================================
@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


@app.get("/architecture", response_class=HTMLResponse)
async def architecture():
    return ARCHITECTURE_HTML


DASHBOARD_HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Fleet Management</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;600&display=swap" rel="stylesheet">
<style>
  :root{
    --bg:#0b0e14;
    --panel:#12161f;
    --panel-2:#161b26;
    --border:#242b38;
    --border-soft:#1c2230;
    --text:#e6e9f0;
    --muted:#8993a8;
    --muted-2:#5c6577;
    --accent:#5b8cff;
    --accent-soft:rgba(91,140,255,0.12);
    --green:#3ecf8e;
    --green-soft:rgba(62,207,142,0.12);
    --red:#f2495c;
    --red-soft:rgba(242,73,92,0.12);
    --amber:#f2b84c;
    --amber-soft:rgba(242,184,76,0.12);
    --radius:14px;
    --shadow:0 4px 24px rgba(0,0,0,0.28);
  }
  *{box-sizing:border-box;}
  html,body{margin:0;padding:0;}
  body{
    font-family:'Inter',-apple-system,sans-serif;
    background:var(--bg);
    color:var(--text);
    min-height:100vh;
    -webkit-font-smoothing:antialiased;
  }
  ::selection{background:var(--accent-soft);}

  /* ---------- Topbar ---------- */
  .topbar{
    position:sticky; top:0; z-index:50;
    display:flex; align-items:center; justify-content:space-between;
    padding:16px 32px; border-bottom:1px solid var(--border-soft);
    background:rgba(11,14,20,0.85); backdrop-filter:blur(10px);
  }
  .brand{display:flex; align-items:center; gap:12px;}
  .brand .logo{
    width:34px; height:34px; border-radius:9px;
    background:linear-gradient(135deg,#5b8cff,#8f6bff);
    display:flex; align-items:center; justify-content:center; font-size:16px;
  }
  .brand-text h1{margin:0; font-size:15.5px; font-weight:700; letter-spacing:-0.01em;}
  .brand-text p{margin:1px 0 0; font-size:11.5px; color:var(--muted-2); font-weight:500;}

  .topbar-right{display:flex; align-items:center; gap:18px;}
  .clock{
    text-align:right; font-family:'JetBrains Mono',monospace;
  }
  .clock .time{font-size:14px; font-weight:600; color:var(--text);}
  .clock .date{font-size:11px; color:var(--muted-2); margin-top:1px;}
  .sync-pill{
    display:flex; align-items:center; gap:7px; font-size:11.5px; color:var(--muted);
    background:var(--panel); border:1px solid var(--border-soft); padding:6px 12px; border-radius:100px;
  }
  .sync-pill .dot{width:6px;height:6px;border-radius:50%; background:var(--green);}
  .sync-pill .dot.stale{background:var(--amber);}

  .arch-btn{
    display:flex; align-items:center; gap:7px; font-size:12px; font-weight:600; color:var(--text);
    background:var(--panel); border:1px solid var(--border-soft); padding:8px 14px; border-radius:10px;
    text-decoration:none; transition:background .12s ease, border-color .12s ease;
  }
  .arch-btn:hover{background:var(--panel-2); border-color:var(--accent);}

  main{max-width:1520px; margin:0 auto; padding:28px 32px 70px;}

  /* ---------- KPI row ---------- */
  .kpis{
    display:grid; grid-template-columns:repeat(6,1fr); gap:1px;
    background:var(--border-soft); border:1px solid var(--border-soft); border-radius:var(--radius);
    overflow:hidden; margin-bottom:36px;
  }
  .kpi{background:var(--panel); padding:18px 20px;}
  .kpi .label{font-size:11px; font-weight:600; color:var(--muted-2); text-transform:uppercase; letter-spacing:0.06em;}
  .kpi .value{font-size:24px; font-weight:700; margin-top:8px; font-family:'JetBrains Mono',monospace; letter-spacing:-0.01em;}
  .kpi .value.green{color:var(--green);}
  .kpi .value.red{color:var(--red);}
  .kpi .value.accent{color:var(--accent);}
  .kpi .value.amber{color:var(--amber);}
  @media (max-width:1100px){ .kpis{grid-template-columns:repeat(3,1fr);} }
  @media (max-width:620px){ .kpis{grid-template-columns:repeat(2,1fr);} }

  /* ---------- Color legend ---------- */
  .legend{
    display:flex; flex-wrap:wrap; align-items:center; gap:18px;
    background:var(--panel); border:1px solid var(--border-soft); border-radius:var(--radius);
    padding:12px 20px; margin-bottom:20px; font-size:12px; color:var(--muted);
  }
  .legend .legend-title{font-weight:700; color:var(--text); font-size:11.5px; text-transform:uppercase; letter-spacing:0.06em; margin-right:4px;}
  .legend-item{display:flex; align-items:center; gap:7px;}
  .legend-swatch{width:13px; height:13px; border-radius:4px; border:1px solid transparent; flex-shrink:0;}

  /* ---------- City groups ---------- */
  .city-group{margin-bottom:30px;}
  .city-label{
    display:flex; align-items:center; gap:8px; font-size:12.5px; font-weight:700;
    color:var(--muted); text-transform:uppercase; letter-spacing:0.07em; margin:0 0 14px 2px;
  }
  .city-label .count{
    background:var(--panel); border:1px solid var(--border-soft); color:var(--muted-2);
    font-size:11px; padding:2px 8px; border-radius:100px; font-weight:600; text-transform:none; letter-spacing:0;
  }

  .grid{display:grid; grid-template-columns:repeat(auto-fit,minmax(420px,1fr)); gap:18px;}

  /* ---------- Station card ---------- */
  .card{
    background:var(--panel); border:1px solid var(--border-soft); border-radius:var(--radius);
    padding:20px; position:relative;
  }
  .card.offline{background:var(--panel); border-color:var(--border-soft);}
  .card.offline .card-body{opacity:0.5;}

  .card-head{display:flex; justify-content:space-between; align-items:flex-start; margin-bottom:16px;}
  .card-head .name{font-size:15.5px; font-weight:700; letter-spacing:-0.01em;}
  .card-head .sub{color:var(--muted-2); font-size:12px; margin-top:2px;}

  .badge{
    display:flex; align-items:center; gap:6px; padding:5px 10px; border-radius:100px;
    font-size:11.5px; font-weight:600;
  }
  .badge.online{background:var(--green-soft); color:var(--green);}
  .badge.offline{background:var(--red-soft); color:var(--red);}
  .badge .bdot{width:6px;height:6px;border-radius:50%; background:currentColor;}

  .menu-wrap{position:relative;}
  .kebab{
    width:28px; height:28px; border-radius:8px; border:1px solid var(--border-soft); background:transparent;
    color:var(--muted); cursor:pointer; display:flex; align-items:center; justify-content:center; font-size:15px;
    margin-left:8px;
  }
  .kebab:hover{background:var(--panel-2); color:var(--text);}
  .menu{
    position:absolute; top:34px; right:0; background:var(--panel-2); border:1px solid var(--border);
    border-radius:10px; box-shadow:var(--shadow); min-width:170px; padding:6px; z-index:20; display:none;
  }
  .menu.open{display:block;}
  .menu button{
    width:100%; text-align:left; background:none; border:none; color:var(--text); font-size:12.5px;
    font-weight:500; padding:8px 10px; border-radius:7px; cursor:pointer; display:flex; align-items:center; gap:8px;
  }
  .menu button:hover{background:rgba(255,255,255,0.05);}
  .menu button.danger{color:var(--red);}
  .menu hr{border:none; border-top:1px solid var(--border-soft); margin:5px 2px;}

  .header-actions{display:flex; align-items:center;}

  .stats-row{display:flex; gap:8px; margin-bottom:14px;}
  .stat-box{flex:1; background:var(--panel-2); border:1px solid var(--border-soft); border-radius:10px; padding:9px 12px;}
  .stat-box .k{font-size:10.5px; color:var(--muted-2); font-weight:600; text-transform:uppercase; letter-spacing:0.04em;}
  .stat-box .v{font-size:16px; font-weight:700; margin-top:3px; font-family:'JetBrains Mono',monospace;}

  /* ---------- Manual charge/discharge control ---------- */
  .mode-control{
    display:grid; grid-template-columns:1fr 1fr 1fr; gap:6px; margin-bottom:14px;
    background:var(--panel-2); border:1px solid var(--border-soft); border-radius:10px; padding:4px;
  }
  .mode-btn{
    border:none; background:transparent; color:var(--muted); font-size:12px; font-weight:600;
    padding:8px 6px; border-radius:7px; cursor:pointer; display:flex; align-items:center; justify-content:center; gap:5px;
    transition:background .12s ease, color .12s ease;
  }
  .mode-btn:hover{color:var(--text);}
  .mode-btn.active.discharge{background:var(--amber-soft); color:var(--amber);}
  .mode-btn.active.idle{background:rgba(137,147,168,0.14); color:var(--text);}
  .mode-btn.active.charge{background:var(--green-soft); color:var(--green);}
  .mode-btn:disabled{opacity:0.4; cursor:not-allowed;}

  .batt-grid{display:grid; grid-template-columns:repeat(10,1fr); gap:4px; margin-bottom:14px;}
  .batt-cell{
    aspect-ratio:1; border-radius:5px; display:flex; align-items:center; justify-content:center;
    font-size:9px; font-weight:600; font-family:'JetBrains Mono',monospace; border:1px solid transparent;
    cursor:pointer; transition:transform .1s ease, filter .1s ease;
  }
  .batt-cell:hover{transform:scale(1.12); filter:brightness(1.15);}

  /* ---------- Battery detail modal ---------- */
  .batt-modal-head{display:flex; align-items:center; justify-content:space-between; margin-bottom:2px;}
  .batt-modal-head .bm-id{font-size:15px; font-weight:700;}
  .batt-modal-sub{font-size:12px; color:var(--muted-2); margin-bottom:16px;}
  .batt-modal-grid{display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:6px;}
  .bm-box{background:var(--panel-2); border:1px solid var(--border-soft); border-radius:10px; padding:10px 12px;}
  .bm-box .k{font-size:10.5px; color:var(--muted-2); font-weight:600; text-transform:uppercase; letter-spacing:0.04em;}
  .bm-box .v{font-size:17px; font-weight:700; margin-top:3px; font-family:'JetBrains Mono',monospace;}

  .footer-row{
    display:flex; justify-content:space-between; align-items:center;
    padding-top:12px; border-top:1px solid var(--border-soft); font-size:11px; color:var(--muted-2);
  }

  .empty{text-align:center; color:var(--muted-2); padding:70px 20px; font-size:13.5px;}

  .toast{
    position:fixed; bottom:24px; right:24px; background:var(--panel-2); border:1px solid var(--border);
    padding:12px 18px; border-radius:10px; box-shadow:var(--shadow); font-size:12.5px; font-weight:600;
    opacity:0; transform:translateY(8px); transition:all .2s ease; z-index:999;
  }
  .toast.show{opacity:1; transform:translateY(0);}
  .toast.ok{border-color:rgba(62,207,142,0.35); color:var(--green);}
  .toast.err{border-color:rgba(242,73,92,0.35); color:var(--red);}

  /* Modal for OTA / rollback */
  .modal-backdrop{
    position:fixed; inset:0; background:rgba(0,0,0,0.55); display:none; align-items:center; justify-content:center; z-index:200;
  }
  .modal-backdrop.open{display:flex;}
  .modal{
    background:var(--panel-2); border:1px solid var(--border); border-radius:14px; padding:22px;
    width:100%; max-width:380px; box-shadow:var(--shadow);
  }
  .modal h3{margin:0 0 4px; font-size:15px; font-weight:700;}
  .modal p{margin:0 0 16px; font-size:12px; color:var(--muted);}
  .modal label{font-size:11.5px; font-weight:600; color:var(--muted); display:block; margin:12px 0 5px;}
  .modal input{
    width:100%; background:var(--bg); border:1px solid var(--border); color:var(--text);
    padding:9px 11px; border-radius:8px; font-size:13px; outline:none;
  }
  .modal input:focus{border-color:var(--accent);}
  .modal-actions{display:flex; gap:8px; margin-top:20px;}
  .modal-actions button{
    flex:1; padding:9px; border-radius:8px; font-size:13px; font-weight:600; cursor:pointer; border:1px solid var(--border-soft);
  }
  .modal-actions .cancel{background:transparent; color:var(--muted);}
  .modal-actions .confirm{background:var(--accent); color:#fff; border-color:var(--accent);}
</style>
</head>
<body>

<div class="topbar">
  <div class="brand">
    <div class="logo">⚡</div>
    <div class="brand-text">
      <h1>Fleet Management</h1>
      <p>Battery Station Network</p>
    </div>
  </div>
  <div class="topbar-right">
    <a class="arch-btn" href="/architecture">🏗️ System Architecture</a>
    <div class="sync-pill"><span class="dot" id="syncDot"></span><span id="syncText">Syncing…</span></div>
    <div class="clock">
      <div class="time" id="clockTime">--:--:--</div>
      <div class="date" id="clockDate">—</div>
    </div>
  </div>
</div>

<main>
  <div class="legend">
    <span class="legend-title">Battery Color Guide</span>
    <div class="legend-item"><span class="legend-swatch" style="background:rgba(62,207,142,0.14); border-color:rgba(62,207,142,0.28);"></span>Charge &gt; 70%</div>
    <div class="legend-item"><span class="legend-swatch" style="background:rgba(242,184,76,0.14); border-color:rgba(242,184,76,0.28);"></span>Charge 35–70%</div>
    <div class="legend-item"><span class="legend-swatch" style="background:rgba(242,73,92,0.14); border-color:rgba(242,73,92,0.28);"></span>Charge &lt; 35%</div>
    <div class="legend-item"><span class="legend-swatch" style="background:#191f2b; border-color:#232b3a;"></span>Offline</div>
    <div class="legend-item" style="margin-right:0; color:var(--muted-2);">💡 Click a battery cell for details</div>
  </div>
  <div class="kpis" id="kpis"></div>
  <div id="container"><div class="empty">Loading fleet data…</div></div>
</main>

<div class="toast" id="toast"></div>

<div class="modal-backdrop" id="modalBackdrop">
  <div class="modal" id="modalBody"></div>
</div>

<script>
const REFRESH_MS = 4000;
const TZ = 'Europe/Berlin';

/* ---------- Berlin date/time formatting ---------- */
function berlinClockParts(date){
  const time = new Intl.DateTimeFormat('en-GB', {timeZone:TZ, hour:'2-digit', minute:'2-digit', second:'2-digit'}).format(date);
  const day = new Intl.DateTimeFormat('en-GB', {timeZone:TZ, day:'numeric', month:'long', year:'numeric'}).format(date);
  return {time, day};
}
function fmtBerlinFull(unixSeconds){
  if(!unixSeconds) return '—';
  const d = new Date(unixSeconds*1000);
  const {time, day} = berlinClockParts(d);
  return `${day}, ${time}`;
}
function fmtAgo(sec){
  if(sec === null || sec === undefined) return 'never';
  if(sec < 5) return 'just now';
  if(sec < 60) return Math.round(sec) + 's ago';
  return Math.round(sec/60) + 'm ago';
}
function tickClock(){
  const now = new Date();
  const {time, day} = berlinClockParts(now);
  document.getElementById('clockTime').textContent = time + ' CET';
  document.getElementById('clockDate').textContent = day;
}
setInterval(tickClock, 1000);
tickClock();

/* ---------- Toast ---------- */
function showToast(msg, ok=true){
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.className = 'toast show ' + (ok ? 'ok' : 'err');
  setTimeout(()=> t.className = 'toast', 2400);
}

/* ---------- Global cache of last loaded stations (for modal lookups) ---------- */
let lastStations = [];

/* ---------- Battery cell color ---------- */
function battColor(b){
  if(!b.online) return {bg:'#191f2b', color:'#4b5468', border:'#232b3a'};
  if(b.charge > 70) return {bg:'rgba(62,207,142,0.14)', color:'#3ecf8e', border:'rgba(62,207,142,0.28)'};
  if(b.charge > 35) return {bg:'rgba(242,184,76,0.14)', color:'#f2b84c', border:'rgba(242,184,76,0.28)'};
  return {bg:'rgba(242,73,92,0.14)', color:'#f2495c', border:'rgba(242,73,92,0.28)'};
}

/* ---------- KPI rendering ---------- */
function renderKpis(o){
  const items = [
    {label:'Stations', value:o.total_stations, cls:''},
    {label:'Online', value:o.online_stations, cls:'green'},
    {label:'Offline', value:o.offline_stations, cls: o.offline_stations>0 ? 'red':''},
    {label:'Batteries Online', value:o.online_batteries + ' / ' + o.total_batteries, cls:'accent'},
    {label:'Avg Charge', value:o.avg_charge + '%', cls:'green'},
    {label:'Avg Temp', value:o.avg_temp + '°C', cls:'amber'},
  ];
  document.getElementById('kpis').innerHTML = items.map(i => `
    <div class="kpi">
      <div class="label">${i.label}</div>
      <div class="value ${i.cls}">${i.value}</div>
    </div>
  `).join('');
}

/* ---------- Station card ---------- */
function renderStationCard(s){
  const battCells = (s.batteries && s.batteries.length ? s.batteries : Array.from({length:s.num_batteries},(_,i)=>({id:i+1,online:false,charge:0,temperature:0})))
    .map(b => {
      const c = battColor(b);
      const title = b.online ? `Battery ${b.id}: ${b.temperature}°C / ${b.charge}%` : `Battery ${b.id}: offline`;
      return `<div class="batt-cell" title="${title}" style="background:${c.bg};color:${c.color};border-color:${c.border}" onclick="openBatteryModal(${s.station_id},${b.id})">${b.id}</div>`;
    }).join('');

  const mode = s.mode || 'idle';
  const disabled = s.online ? '' : 'disabled';

  return `
    <div class="card ${s.online ? '' : 'offline'}">
      <div class="card-head">
        <div>
          <div class="name">${s.station_name}</div>
          <div class="sub">${s.city}</div>
        </div>
        <div class="header-actions">
          <div class="badge ${s.online ? 'online':'offline'}"><span class="bdot"></span>${s.online ? 'Online' : 'Offline'}</div>
          <div class="menu-wrap">
            <button class="kebab" onclick="toggleMenu(event, ${s.station_id})">⋮</button>
            <div class="menu" id="menu-${s.station_id}">
              <button onclick="cmd(${s.station_id},'restart')">↻ Restart Edge</button>
              <hr>
              <button onclick="openOtaModal(${s.station_id})">📦 OTA Update</button>
              <button onclick="openRollbackModal(${s.station_id})">⏪ Rollback</button>
            </div>
          </div>
        </div>
      </div>

      <div class="card-body">
        <div class="stats-row">
          <div class="stat-box"><div class="k">Batteries</div><div class="v">${s.online_batteries}/${s.num_batteries}</div></div>
          <div class="stat-box"><div class="k">Avg Charge</div><div class="v">${s.online ? s.avg_charge + '%' : '—'}</div></div>
          <div class="stat-box"><div class="k">Avg Temp</div><div class="v">${s.online ? s.avg_temp + '°C' : '—'}</div></div>
        </div>

        <div class="mode-control">
          <button class="mode-btn ${mode==='discharging'?'active discharge':''}" ${disabled} onclick="setMode(${s.station_id},'discharge_all')">⬇ Discharge</button>
          <button class="mode-btn ${mode==='idle'?'active idle':''}" ${disabled} onclick="setMode(${s.station_id},'idle')">■ Idle</button>
          <button class="mode-btn ${mode==='charging'?'active charge':''}" ${disabled} onclick="setMode(${s.station_id},'charge_all')">⬆ Charge</button>
        </div>

        <div class="batt-grid">${battCells}</div>

        <div class="footer-row">
          <span title="${fmtBerlinFull(s.timestamp)}">🕐 ${fmtAgo(s.seconds_since_seen)}</span>
          <span>${s.last_status ? s.last_status : ''}</span>
        </div>
      </div>
    </div>
  `;
}

/* ---------- Kebab menu ---------- */
function toggleMenu(e, id){
  e.stopPropagation();
  document.querySelectorAll('.menu.open').forEach(m => { if(m.id !== `menu-${id}`) m.classList.remove('open'); });
  document.getElementById(`menu-${id}`).classList.toggle('open');
}
document.addEventListener('click', () => document.querySelectorAll('.menu.open').forEach(m => m.classList.remove('open')));

/* ---------- Commands ---------- */
async function sendCommand(id, body){
  try{
    const r = await fetch(`/api/stations/${id}/command`, {
      method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)
    });
    if(!r.ok){ const d = await r.json(); throw new Error(d.detail || 'failed'); }
    showToast('Command sent: ' + body.command, true);
    setTimeout(loadAll, 600);
  } catch(e){
    showToast(e.message, false);
  }
}

function setMode(id, command){
  sendCommand(id, {command});
}

function cmd(id, command){
  sendCommand(id, {command});
}

/* ---------- Modals (OTA / Rollback / Battery detail) ---------- */
function closeModal(){ document.getElementById('modalBackdrop').classList.remove('open'); }

function openBatteryModal(stationId, batteryId){
  const s = lastStations.find(st => st.station_id === stationId);
  if(!s){ showToast('Station data not available', false); return; }
  const b = (s.batteries || []).find(x => x.id === batteryId) || {id: batteryId, online:false, temperature:null, charge:null};
  const c = battColor(b);
  const statusLabel = b.online ? 'Online' : 'Offline';
  const statusColor = b.online ? 'var(--green)' : 'var(--red)';
  const level = b.online ? (b.charge > 70 ? 'High' : (b.charge > 35 ? 'Medium' : 'Low')) : '—';

  document.getElementById('modalBody').innerHTML = `
    <div class="batt-modal-head">
      <span class="bm-id" style="display:flex;align-items:center;gap:9px;">
        <span style="width:16px;height:16px;border-radius:5px;display:inline-block;background:${c.bg};border:1px solid ${c.border};"></span>
        Battery #${b.id}
      </span>
      <span style="font-size:12px;font-weight:700;color:${statusColor};">${statusLabel}</span>
    </div>
    <div class="batt-modal-sub">${s.station_name} · ${s.city}</div>
    <div class="batt-modal-grid">
      <div class="bm-box"><div class="k">Temperature</div><div class="v">${b.online ? b.temperature + '°C' : '—'}</div></div>
      <div class="bm-box"><div class="k">Charge</div><div class="v">${b.online ? b.charge + '%' : '—'}</div></div>
      <div class="bm-box"><div class="k">Level</div><div class="v">${level}</div></div>
      <div class="bm-box"><div class="k">Last Update</div><div class="v" style="font-size:12px;">${fmtAgo(s.seconds_since_seen)}</div></div>
    </div>
    <div class="modal-actions">
      <button class="cancel" onclick="closeModal()">Close</button>
    </div>
  `;
  document.getElementById('modalBackdrop').classList.add('open');
}

function openOtaModal(id){
  document.getElementById('modalBody').innerHTML = `
    <h3>OTA Update</h3>
    <p>Push a new edge_agent.py build from GitHub to station ${id}.</p>
    <label>Version</label>
    <input id="otaVersion" placeholder="v1.2.0">
    <label>GitHub raw URL</label>
    <input id="otaUrl" placeholder="https://raw.githubusercontent.com/.../edge_agent.py">
    <label>SHA256 (optional)</label>
    <input id="otaSha" placeholder="leave empty to skip">
    <div class="modal-actions">
      <button class="cancel" onclick="closeModal()">Cancel</button>
      <button class="confirm" onclick="submitOta(${id})">Push Update</button>
    </div>
  `;
  document.getElementById('modalBackdrop').classList.add('open');
}
function submitOta(id){
  const version = document.getElementById('otaVersion').value.trim();
  const url = document.getElementById('otaUrl').value.trim();
  const sha256 = document.getElementById('otaSha').value.trim() || undefined;
  if(!version || !url){ showToast('Version and URL are required', false); return; }
  closeModal();
  sendCommand(id, {command:'ota_update', version, url, sha256});
}

function openRollbackModal(id){
  document.getElementById('modalBody').innerHTML = `
    <h3>Rollback</h3>
    <p>Restore the previous local backup on station ${id}.</p>
    <label>Version label</label>
    <input id="rbVersion" placeholder="v1.1.0">
    <div class="modal-actions">
      <button class="cancel" onclick="closeModal()">Cancel</button>
      <button class="confirm" onclick="submitRollback(${id})">Rollback</button>
    </div>
  `;
  document.getElementById('modalBackdrop').classList.add('open');
}
function submitRollback(id){
  const version = document.getElementById('rbVersion').value.trim();
  if(!version){ showToast('Version label is required', false); return; }
  closeModal();
  sendCommand(id, {command:'rollback', version});
}
document.getElementById('modalBackdrop').addEventListener('click', (e) => { if(e.target.id === 'modalBackdrop') closeModal(); });

/* ---------- Main load loop (silent, no manual refresh button) ---------- */
async function loadAll(){
  try{
    const [ovRes, stRes] = await Promise.all([fetch('/api/overview'), fetch('/api/stations')]);
    if(!ovRes.ok || !stRes.ok) throw new Error('fetch failed');
    const overview = await ovRes.json();
    const stations = await stRes.json();
    lastStations = stations;

    renderKpis(overview);
    document.getElementById('syncDot').className = 'dot';
    document.getElementById('syncText').textContent = 'Live · synced ' + berlinClockParts(new Date()).time;

    if(!stations.length){
      document.getElementById('container').innerHTML = '<div class="empty">No stations configured.</div>';
      return;
    }

    const cities = {};
    for(const s of stations){
      if(!cities[s.city]) cities[s.city] = [];
      cities[s.city].push(s);
    }

    let html = '';
    for(const city of Object.keys(cities).sort()){
      html += `<div class="city-group">
        <div class="city-label">${city} <span class="count">${cities[city].length} station${cities[city].length>1?'s':''}</span></div>
        <div class="grid">${cities[city].map(renderStationCard).join('')}</div>
      </div>`;
    }
    document.getElementById('container').innerHTML = html;

  } catch(e){
    document.getElementById('syncDot').className = 'dot stale';
    document.getElementById('syncText').textContent = 'Connection issue';
  }
}

loadAll();
setInterval(loadAll, REFRESH_MS);
</script>
</body>
</html>
"""


ARCHITECTURE_HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Fleet Management — System Architecture</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;600&display=swap" rel="stylesheet">
<style>
  :root{
    --bg:#0b0e14; --panel:#12161f; --panel-2:#161b26; --border:#242b38; --border-soft:#1c2230;
    --text:#e6e9f0; --muted:#8993a8; --muted-2:#5c6577;
    --accent:#5b8cff; --accent-soft:rgba(91,140,255,0.12);
    --green:#3ecf8e; --green-soft:rgba(62,207,142,0.12);
    --red:#f2495c; --red-soft:rgba(242,73,92,0.12);
    --amber:#f2b84c; --amber-soft:rgba(242,184,76,0.12);
    --purple:#8f6bff; --purple-soft:rgba(143,107,255,0.12);
    --gray:#8993a8; --gray-soft:rgba(137,147,168,0.12);
    --radius:14px; --shadow:0 4px 24px rgba(0,0,0,0.28);
  }
  *{box-sizing:border-box;}
  html,body{margin:0;padding:0;}
  body{font-family:'Inter',-apple-system,sans-serif; background:var(--bg); color:var(--text); min-height:100vh; -webkit-font-smoothing:antialiased;}

  .topbar{
    position:sticky; top:0; z-index:50; display:flex; align-items:center; justify-content:space-between;
    padding:16px 32px; border-bottom:1px solid var(--border-soft);
    background:rgba(11,14,20,0.85); backdrop-filter:blur(10px);
  }
  .brand{display:flex; align-items:center; gap:12px;}
  .brand .logo{width:34px; height:34px; border-radius:9px; background:linear-gradient(135deg,#5b8cff,#8f6bff); display:flex; align-items:center; justify-content:center; font-size:16px;}
  .brand-text h1{margin:0; font-size:15.5px; font-weight:700; letter-spacing:-0.01em;}
  .brand-text p{margin:1px 0 0; font-size:11.5px; color:var(--muted-2); font-weight:500;}
  .back-btn{
    display:flex; align-items:center; gap:7px; font-size:12px; font-weight:600; color:var(--text);
    background:var(--panel); border:1px solid var(--border-soft); padding:8px 14px; border-radius:10px; text-decoration:none;
    transition:background .12s ease, border-color .12s ease;
  }
  .back-btn:hover{background:var(--panel-2); border-color:var(--accent);}

  main{max-width:1580px; margin:0 auto; padding:32px 32px 80px;}

  .hero{margin-bottom:28px;}
  .hero h2{margin:0 0 8px; font-size:23px; font-weight:800; letter-spacing:-0.02em;}
  .hero p{margin:0; font-size:13.5px; color:var(--muted); max-width:760px; line-height:1.6;}

  .diagram-card{
    background:var(--panel); border:1px solid var(--border-soft); border-radius:var(--radius);
    padding:20px 12px; margin-bottom:32px; overflow-x:auto;
  }
  .diagram-card svg{display:block; margin:0 auto; min-width:1100px;}

  .legend-strip{
    display:flex; flex-wrap:wrap; gap:16px; align-items:center;
    background:var(--panel); border:1px solid var(--border-soft); border-radius:var(--radius);
    padding:14px 20px; margin-bottom:36px; font-size:12px; color:var(--muted);
  }
  .legend-strip .li{display:flex; align-items:center; gap:8px;}
  .legend-strip .sw{width:22px; height:3px; border-radius:2px; flex-shrink:0;}

  .section-title{font-size:12px; font-weight:700; color:var(--muted); text-transform:uppercase; letter-spacing:0.08em; margin:0 0 16px 2px;}

  .layer-grid{display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:16px;}
  .layer-card{
    background:var(--panel); border:1px solid var(--border-soft); border-radius:var(--radius); padding:18px;
    border-top:3px solid var(--accent);
  }
  .layer-card.green{border-top-color:var(--green);}
  .layer-card.blue{border-top-color:var(--accent);}
  .layer-card.amber{border-top-color:var(--amber);}
  .layer-card.purple{border-top-color:var(--purple);}
  .layer-card.gray{border-top-color:var(--gray);}
  .layer-card .lc-head{display:flex; align-items:center; gap:10px; margin-bottom:6px;}
  .layer-card .lc-icon{font-size:19px;}
  .layer-card h3{margin:0; font-size:14px; font-weight:700; letter-spacing:-0.01em;}
  .layer-card .lc-sub{font-size:11px; color:var(--muted-2); font-family:'JetBrains Mono',monospace; margin-bottom:12px;}
  .layer-card ul{margin:0; padding-left:18px; font-size:12px; color:var(--muted); line-height:1.9;}
</style>
</head>
<body>

<div class="topbar">
  <div class="brand">
    <div class="logo">⚡</div>
    <div class="brand-text">
      <h1>Fleet Management</h1>
      <p>System Architecture</p>
    </div>
  </div>
  <a class="back-btn" href="/">← Back to Dashboard</a>
</div>

<main>
  <div class="hero">
    <h2>End-to-end data flow</h2>
    <p>From physical battery hardware (simulated over Modbus TCP) through the edge gateway layer, the EMQX MQTT broker, the FastAPI backend, and finally the operator's browser dashboard — including the reverse path for remote commands and GitHub-based OTA updates.</p>
  </div>

  <div class="diagram-card">
  <svg viewBox="0 0 1800 580" xmlns="http://www.w3.org/2000/svg" font-family="Inter, sans-serif">
    <defs>
      <linearGradient id="gGreen" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" stop-color="#16351f"/><stop offset="1" stop-color="#0f1a14"/>
      </linearGradient>
      <linearGradient id="gBlue" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" stop-color="#182238"/><stop offset="1" stop-color="#111624"/>
      </linearGradient>
      <linearGradient id="gAmber" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" stop-color="#332918"/><stop offset="1" stop-color="#1c1911"/>
      </linearGradient>
      <linearGradient id="gPurple" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" stop-color="#241c3d"/><stop offset="1" stop-color="#161326"/>
      </linearGradient>
      <linearGradient id="gGray" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0" stop-color="#1c212c"/><stop offset="1" stop-color="#12161f"/>
      </linearGradient>
      <filter id="softShadow" x="-30%" y="-30%" width="160%" height="160%">
        <feDropShadow dx="0" dy="6" stdDeviation="10" flood-color="#000" flood-opacity="0.35"/>
      </filter>
      <marker id="arrGreen" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
        <path d="M0,0 L10,5 L0,10 Z" fill="#3ecf8e"/>
      </marker>
      <marker id="arrBlue" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
        <path d="M0,0 L10,5 L0,10 Z" fill="#5b8cff"/>
      </marker>
      <marker id="arrPurple" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
        <path d="M0,0 L10,5 L0,10 Z" fill="#8f6bff"/>
      </marker>
      <marker id="arrGray" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
        <path d="M0,0 L10,5 L0,10 Z" fill="#8993a8"/>
      </marker>
    </defs>

    <style>
      .n-title{fill:#e6e9f0; font-size:14.5px; font-weight:700; letter-spacing:-0.01em;}
      .n-sub{fill:#8993a8; font-size:10px; font-family:'JetBrains Mono',monospace;}
      .n-bullet{fill:#aab2c5; font-size:10.5px;}
      .n-chip-text{fill:#c7cee0; font-size:10.5px; font-weight:600;}
      .lbl-title{fill:#e6e9f0; font-size:11px; font-weight:700;}
      .lbl-sub{fill:#8993a8; font-size:9px; font-family:'JetBrains Mono',monospace;}
      .box{stroke-width:1.4;}
    </style>

    <!-- ============ GitHub node ============ -->
    <rect x="420" y="18" width="260" height="88" rx="14" fill="url(#gGray)" stroke="#3a4152" class="box" filter="url(#softShadow)"/>
    <text x="444" y="46" class="n-title" font-size="13">🐙 GITHUB REPO</text>
    <text x="444" y="63" class="n-sub">raw.githubusercontent.com</text>
    <text x="444" y="82" class="n-bullet">OTA source for edge_agent.py builds</text>

    <!-- GitHub -> Edge Agents connector -->
    <line x1="550" y1="106" x2="550" y2="139" stroke="#8993a8" stroke-width="2" stroke-dasharray="5,4" marker-end="url(#arrGray)"/>
    <rect x="586" y="98" width="150" height="40" rx="9" fill="#161b26" stroke="#242b38"/>
    <text x="600" y="113" class="lbl-title">🌐 HTTPS · OTA</text>
    <text x="600" y="128" class="lbl-sub">download + SHA256 verify</text>

    <!-- ============ Node A: Battery Stations ============ -->
    <rect x="20" y="140" width="260" height="380" rx="16" fill="url(#gGreen)" stroke="#2c5c40" class="box" filter="url(#softShadow)"/>
    <text x="46" y="176" class="n-title" font-size="13.5">🔋 BATTERY STATIONS</text>
    <text x="46" y="194" class="n-sub">Modbus TCP simulation</text>
    <line x1="46" y1="206" x2="254" y2="206" stroke="#2c5c40"/>

    <rect x="46" y="222" width="208" height="36" rx="9" fill="#0f1a14" stroke="#2c5c40"/>
    <text x="58" y="245" class="n-chip-text">Berlin · :5021 :5022</text>
    <rect x="46" y="266" width="208" height="36" rx="9" fill="#0f1a14" stroke="#2c5c40"/>
    <text x="58" y="289" class="n-chip-text">Hamburg · :5024 :5025</text>
    <rect x="46" y="310" width="208" height="36" rx="9" fill="#0f1a14" stroke="#2c5c40"/>
    <text x="58" y="333" class="n-chip-text">Nürnberg · :5028</text>

    <line x1="46" y1="366" x2="254" y2="366" stroke="#2c5c40"/>
    <text x="46" y="388" class="n-bullet">• 5 stations · 20 batteries each</text>
    <text x="46" y="406" class="n-bullet">• 3 regs/battery: temp, charge,</text>
    <text x="58" y="422" class="n-bullet">online</text>
    <text x="46" y="440" class="n-bullet">• +1 control register</text>
    <text x="46" y="458" class="n-bullet">(0=idle 1=charge 2=discharge)</text>

    <!-- Connector A -> B -->
    <line x1="280" y1="330" x2="416" y2="330" stroke="#3ecf8e" stroke-width="2.4" marker-end="url(#arrGreen)" marker-start="url(#arrGreen)"/>
    <rect x="288" y="296" width="120" height="40" rx="9" fill="#161b26" stroke="#242b38"/>
    <text x="300" y="311" class="lbl-title">⚡ MODBUS TCP</text>
    <text x="300" y="326" class="lbl-sub">read / write registers</text>

    <!-- ============ Node B: Edge Agents ============ -->
    <rect x="420" y="140" width="260" height="380" rx="16" fill="url(#gBlue)" stroke="#33507e" class="box" filter="url(#softShadow)"/>
    <text x="446" y="176" class="n-title" font-size="13.5">🖥️ EDGE AGENTS</text>
    <text x="446" y="194" class="n-sub">edge_agent.py · 1 per station</text>
    <line x1="446" y1="206" x2="654" y2="206" stroke="#33507e"/>

    <g font-family="'JetBrains Mono',monospace" font-size="11" font-weight="700" fill="#c7cee0" text-anchor="middle">
      <rect x="446" y="222" width="36" height="36" rx="8" fill="#111624" stroke="#33507e"/><text x="464" y="245">1</text>
      <rect x="490" y="222" width="36" height="36" rx="8" fill="#111624" stroke="#33507e"/><text x="508" y="245">2</text>
      <rect x="534" y="222" width="36" height="36" rx="8" fill="#111624" stroke="#33507e"/><text x="552" y="245">3</text>
      <rect x="578" y="222" width="36" height="36" rx="8" fill="#111624" stroke="#33507e"/><text x="596" y="245">4</text>
      <rect x="622" y="222" width="36" height="36" rx="8" fill="#111624" stroke="#33507e"/><text x="640" y="245">5</text>
    </g>

    <line x1="446" y1="278" x2="654" y2="278" stroke="#33507e"/>
    <text x="446" y="300" class="n-bullet">• Modbus TCP client (poll 3s)</text>
    <text x="446" y="320" class="n-bullet">• MQTT publish + subscribe</text>
    <text x="446" y="340" class="n-bullet">• Last-Will status (LWT)</text>
    <text x="446" y="360" class="n-bullet">• Remote restart</text>
    <text x="446" y="380" class="n-bullet">• Charge / discharge / idle</text>
    <text x="446" y="400" class="n-bullet">• OTA update (GitHub) + rollback</text>

    <!-- Connector B <-> C -->
    <line x1="680" y1="330" x2="796" y2="330" stroke="#5b8cff" stroke-width="2.4" marker-end="url(#arrBlue)" marker-start="url(#arrBlue)"/>
    <rect x="670" y="284" width="136" height="48" rx="9" fill="#161b26" stroke="#242b38"/>
    <text x="682" y="300" class="lbl-title">📡 MQTT</text>
    <text x="682" y="313" class="lbl-sub">PUB data,status</text>
    <text x="682" y="326" class="lbl-sub">SUB command</text>

    <!-- ============ Node C: EMQX Broker ============ -->
    <rect x="800" y="220" width="220" height="220" rx="16" fill="url(#gAmber)" stroke="#7a5c22" class="box" filter="url(#softShadow)"/>
    <text x="826" y="256" class="n-title" font-size="13.5">📡 EMQX BROKER</text>
    <text x="826" y="274" class="n-sub">127.0.0.1:1883 · MQTT</text>
    <line x1="826" y1="286" x2="994" y2="286" stroke="#7a5c22"/>
    <text x="826" y="308" class="n-bullet" font-family="'JetBrains Mono',monospace">battery/{id}/data</text>
    <text x="826" y="328" class="n-bullet" font-family="'JetBrains Mono',monospace">battery/{id}/status</text>
    <text x="826" y="348" class="n-bullet" font-family="'JetBrains Mono',monospace">battery/{id}/command</text>
    <text x="826" y="376" class="n-bullet">Central pub/sub hub — no</text>
    <text x="826" y="392" class="n-bullet">direct edge ↔ backend link</text>

    <!-- Connector C <-> D -->
    <line x1="1020" y1="330" x2="1156" y2="330" stroke="#5b8cff" stroke-width="2.4" marker-end="url(#arrBlue)" marker-start="url(#arrBlue)"/>
    <rect x="1028" y="284" width="140" height="48" rx="9" fill="#161b26" stroke="#242b38"/>
    <text x="1040" y="300" class="lbl-title">📡 MQTT</text>
    <text x="1040" y="313" class="lbl-sub">SUB +/data, +/status</text>
    <text x="1040" y="326" class="lbl-sub">PUB command</text>

    <!-- ============ Node D: Backend Server ============ -->
    <rect x="1160" y="140" width="280" height="380" rx="16" fill="url(#gBlue)" stroke="#33507e" class="box" filter="url(#softShadow)"/>
    <text x="1186" y="176" class="n-title" font-size="13.5">⚙️ BACKEND SERVER</text>
    <text x="1186" y="194" class="n-sub">FastAPI · backend_server.py</text>
    <line x1="1186" y1="206" x2="1414" y2="206" stroke="#33507e"/>
    <text x="1186" y="230" class="n-bullet">• MQTT subscriber — aggregates</text>
    <text x="1198" y="248" class="n-bullet">live state per station/battery</text>
    <text x="1186" y="270" class="n-bullet">• Offline detection (12s timeout)</text>
    <text x="1186" y="292" class="n-bullet">• REST API: /api/overview,</text>
    <text x="1198" y="310" class="n-bullet">/api/stations</text>
    <text x="1186" y="332" class="n-bullet">• Command relay → MQTT publish</text>
    <text x="1186" y="354" class="n-bullet">• Serves dashboard HTML/JS</text>
    <text x="1186" y="376" class="n-bullet">• In-memory station registry</text>
    <text x="1198" y="394" class="n-bullet">(stations_config.py)</text>

    <!-- Connector D <-> E -->
    <line x1="1440" y1="330" x2="1556" y2="330" stroke="#8f6bff" stroke-width="2.4" marker-end="url(#arrPurple)" marker-start="url(#arrPurple)"/>
    <rect x="1432" y="284" width="140" height="48" rx="9" fill="#161b26" stroke="#242b38"/>
    <text x="1444" y="300" class="lbl-title">🌐 REST · JSON</text>
    <text x="1444" y="313" class="lbl-sub">GET poll every 4s</text>
    <text x="1444" y="326" class="lbl-sub">POST /command</text>

    <!-- ============ Node E: Web Dashboard ============ -->
    <rect x="1560" y="220" width="220" height="220" rx="16" fill="url(#gPurple)" stroke="#4d3d80" class="box" filter="url(#softShadow)"/>
    <text x="1586" y="256" class="n-title" font-size="13.5">🖥 WEB DASHBOARD</text>
    <text x="1586" y="274" class="n-sub">Browser · operator UI</text>
    <line x1="1586" y1="286" x2="1754" y2="286" stroke="#4d3d80"/>
    <text x="1586" y="308" class="n-bullet">• Live station &amp; battery cards</text>
    <text x="1586" y="328" class="n-bullet">• Charge / discharge / restart</text>
    <text x="1586" y="348" class="n-bullet">• OTA update &amp; rollback</text>
    <text x="1586" y="368" class="n-bullet">• Battery detail modal</text>
    <text x="1586" y="388" class="n-bullet">• Auto-refresh every 4s</text>

  </svg>
  </div>

  <div class="legend-strip">
    <div class="li"><span class="sw" style="background:#3ecf8e;"></span>Modbus TCP (field bus, bidirectional read/write)</div>
    <div class="li"><span class="sw" style="background:#5b8cff;"></span>MQTT pub/sub (telemetry up, commands down)</div>
    <div class="li"><span class="sw" style="background:#8f6bff;"></span>REST/HTTP JSON (dashboard ↔ backend)</div>
    <div class="li"><span class="sw" style="background:#8993a8; border-top:2px dashed #8993a8; background:none; height:0;"></span>HTTPS (GitHub OTA download)</div>
  </div>

  <div class="section-title">Component Reference</div>
  <div class="layer-grid">
    <div class="layer-card green">
      <div class="lc-head"><span class="lc-icon">🔋</span><h3>Battery Stations</h3></div>
      <div class="lc-sub">modbus_simulation/ · pymodbus server</div>
      <ul>
        <li>5 simulated stations, 20 batteries each</li>
        <li>Berlin ×2, Hamburg ×2, Nürnberg ×1</li>
        <li>Holding registers: temperature, charge %, online flag</li>
        <li>1 control register for charge/discharge/idle mode</li>
      </ul>
    </div>
    <div class="layer-card blue">
      <div class="lc-head"><span class="lc-icon">🖥️</span><h3>Edge Agents</h3></div>
      <div class="lc-sub">server/edge_agent.py · pymodbus + paho-mqtt</div>
      <ul>
        <li>One process per station, polls Modbus every 3s</li>
        <li>Publishes battery/{id}/data and /status (LWT)</li>
        <li>Subscribes to battery/{id}/command</li>
        <li>Handles restart, charge/discharge, OTA, rollback</li>
      </ul>
    </div>
    <div class="layer-card amber">
      <div class="lc-head"><span class="lc-icon">📡</span><h3>EMQX Broker</h3></div>
      <div class="lc-sub">External MQTT broker · 127.0.0.1:1883</div>
      <ul>
        <li>Decouples edge agents from the backend</li>
        <li>Routes topics: data, status, command per station</li>
        <li>Runs as a standalone local service</li>
      </ul>
    </div>
    <div class="layer-card blue">
      <div class="lc-head"><span class="lc-icon">⚙️</span><h3>Backend Server</h3></div>
      <div class="lc-sub">server/backend_server.py · FastAPI + paho-mqtt</div>
      <ul>
        <li>Subscribes to all battery/+/data and /status topics</li>
        <li>Maintains in-memory fleet state, flags offline stations</li>
        <li>Exposes REST API and serves the dashboard UI</li>
        <li>Relays operator commands back onto MQTT</li>
      </ul>
    </div>
    <div class="layer-card purple">
      <div class="lc-head"><span class="lc-icon">🖥</span><h3>Web Dashboard</h3></div>
      <div class="lc-sub">Browser · served by backend_server.py</div>
      <ul>
        <li>Live fleet overview with per-city grouping</li>
        <li>Battery color-coded grid + detail modal</li>
        <li>Charge / discharge / restart / OTA / rollback controls</li>
        <li>Polls REST API every 4 seconds</li>
      </ul>
    </div>
    <div class="layer-card gray">
      <div class="lc-head"><span class="lc-icon">🐙</span><h3>GitHub Repo</h3></div>
      <div class="lc-sub">raw.githubusercontent.com</div>
      <ul>
        <li>Hosts edge_agent.py build versions</li>
        <li>Edge agent downloads over HTTPS on OTA command</li>
        <li>Optional SHA256 verification before swap + restart</li>
        <li>Local backup kept for rollback</li>
      </ul>
    </div>
  </div>
</main>
</body>
</html>
"""


if __name__ == "__main__":
    print("=" * 60)
    print("🚀 Starting Fleet Management Backend Server")
    print("📡 Dashboard: http://127.0.0.1:8000")
    print("=" * 60)
    uvicorn.run(app, host="0.0.0.0", port=8000)
