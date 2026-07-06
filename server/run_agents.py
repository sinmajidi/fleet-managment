"""
اجرای همه Edge Agent ها با یک دستور (فقط برای تست لوکال؛ در محیط واقعی هر
Edge Agent روی کامپیوتر ادج خودش، جدا، اجرا می‌شود).
"""

import os
import subprocess
import time
import sys

from stations_config import STATIONS

def main():
    print("=" * 60)
    print("🚀 Starting all Edge Agents...")
    print("=" * 60)

    processes = []

    for station in STATIONS:
        env = os.environ.copy()
        sid = station["id"]
        env[f"STATION_{sid}_NAME"] = station["name"]
        env[f"STATION_{sid}_CITY"] = station["city"]
        env[f"STATION_{sid}_PORT"] = str(station["modbus_port"])

        print(f"  ✅ Agent {sid}: {station['name']} ({station['city']}) -> modbus:{station['modbus_port']}")
        p = subprocess.Popen(
            [sys.executable, "edge_agent.py", "--station-id", str(sid)],
            env=env,
        )
        processes.append(p)
        time.sleep(0.5)

    print("\n✅ All agents running!")
    print("⏳ Press Ctrl+C to stop...")
    print("=" * 60)

    try:
        for p in processes:
            p.wait()
    except KeyboardInterrupt:
        print("\n🛑 Stopping...")
        for p in processes:
            p.terminate()
        print("✅ Done.")

if __name__ == "__main__":
    main()
