import subprocess
import time
import sys

STATIONS = [
    {"name": "Berlin1", "port": 5021, "sim": "station_berlin1.py", "reader": "reader_berlin1.py"},
    {"name": "Berlin2", "port": 5022, "sim": "station_berlin2.py", "reader": "reader_berlin2.py"},
    {"name": "Hamburg1", "port": 5024, "sim": "station_hamburg1.py", "reader": "reader_hamburg1.py"},
    {"name": "Hamburg2", "port": 5025, "sim": "station_hamburg2.py", "reader": "reader_hamburg2.py"},
    {"name": "Nuernberg1", "port": 5028, "sim": "station_nuernberg1.py", "reader": "reader_nuernberg1.py"},
]

def main():
    print("=" * 60)
    print("🚀 Starting all stations and readers...")
    print("=" * 60)
    
    processes = []
    
    print("\n📡 Starting simulators...")
    for station in STATIONS:
        print(f"  ✅ {station['name']} on port {station['port']}")
        p = subprocess.Popen([sys.executable, station['sim']])
        processes.append(p)
        time.sleep(0.3)
    
    print("\n📡 Starting readers...")
    for station in STATIONS:
        print(f"  ✅ Reader for {station['name']}")
        p = subprocess.Popen([sys.executable, station['reader']])
        processes.append(p)
        time.sleep(0.2)
    
    print("\n" + "=" * 60)
    print("✅ ALL SYSTEMS RUNNING!")
    print("⏳ Press Ctrl+C to stop...")
    print("=" * 60)
    
    try:
        for p in processes:
            p.wait()
    except KeyboardInterrupt:
        print("\n🛑 Stopping all...")
        for p in processes:
            p.terminate()
        print("✅ Done.")

if __name__ == "__main__":
    main()