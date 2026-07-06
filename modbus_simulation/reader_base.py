"""
Battery Reader - ابزار تست دستی (CLI) برای خواندن/کنترل یک استیشن.
این فایل فقط برای تست محلی است؛ در پایپ‌لاین اصلی edge_agent.py جایگزین آن می‌شود.
"""

import time
from pymodbus.client import ModbusTcpClient

REGISTERS_PER_BATTERY = 3
MODE_IDLE = 0
MODE_CHARGE = 1
MODE_DISCHARGE = 2


class BatteryReader:
    def __init__(self, station_name, station_id, port, num_batteries=20):
        self.station_name = station_name
        self.station_id = station_id
        self.port = port
        self.num_batteries = num_batteries
        self.control_addr = num_batteries * REGISTERS_PER_BATTERY
        self.client = ModbusTcpClient("127.0.0.1", port=port)
        self.connected = False

    def connect(self):
        if not self.connected:
            if self.client.connect():
                self.connected = True
                print(f"✅ Connected to {self.station_name}")
                return True
            else:
                print(f"❌ Cannot connect to {self.station_name}")
                return False
        return True

    def disconnect(self):
        self.client.close()
        self.connected = False

    def read_batteries(self):
        if not self.connect():
            return None

        try:
            result = self.client.read_holding_registers(
                0, count=self.num_batteries * REGISTERS_PER_BATTERY, slave=1
            )

            if result.isError():
                print(f"❌ Error reading {self.station_name}")
                return None

            batteries = []
            for i in range(self.num_batteries):
                base = i * REGISTERS_PER_BATTERY
                temp = result.registers[base] / 10.0
                charge = result.registers[base + 1]
                online = bool(result.registers[base + 2])
                batteries.append({
                    'id': i + 1,
                    'temperature': temp,
                    'charge': charge,
                    'online': online,
                })

            return batteries

        except Exception as e:
            print(f"❌ Error: {e}")
            self.disconnect()
            return None

    def set_mode(self, mode: int):
        """0 = idle, 1 = charge all, 2 = discharge all"""
        if not self.connect():
            return False
        try:
            result = self.client.write_register(self.control_addr, mode, slave=1)
            if result.isError():
                print(f"❌ Failed to set mode: {result}")
                return False
            print(f"✅ Station mode set to {mode} on {self.station_name}")
            return True
        except Exception as e:
            print(f"❌ Error setting mode: {e}")
            self.disconnect()
            return False

    def print_batteries(self, batteries):
        if not batteries:
            return

        online_count = sum(1 for b in batteries if b['online'])
        print(f"\n📊 {self.station_name} - {time.strftime('%H:%M:%S')} | Online batteries: {online_count}/{len(batteries)}")
        print("-" * 60)

        for b in batteries:
            if not b['online']:
                print(f"  B{b['id']:2d}: ⚫ OFFLINE (last: {b['temperature']:.1f}°C / {b['charge']:.1f}%)")
                continue

            charge = b['charge']
            temp = b['temperature']

            if charge > 80:
                status = "🔋 High"
            elif charge > 50:
                status = "🔋 Med"
            elif charge > 20:
                status = "🪫 Low"
            else:
                status = "⚡ Crit"

            print(f"  B{b['id']:2d}: Temp {temp:5.1f}°C | Charge {charge:5.1f}% | {status}")

        online_batteries = [b for b in batteries if b['online']]
        if online_batteries:
            avg_temp = sum(b['temperature'] for b in online_batteries) / len(online_batteries)
            avg_charge = sum(b['charge'] for b in online_batteries) / len(online_batteries)
            print("-" * 60)
            print(f"📊 AVG (online only): Temp {avg_temp:.1f}°C | Charge {avg_charge:.1f}%")

    def run(self, poll_interval=2):
        print(f"🔄 Reading {self.station_name}...")
        print("   Commands: charge_all | discharge_all | idle | quit")
        print("=" * 60)

        while True:
            try:
                batteries = self.read_batteries()
                if batteries:
                    self.print_batteries(batteries)

                cmd = input("\n> ").strip().lower()

                if cmd == 'quit':
                    print(f"🛑 Reader for {self.station_name} stopped.")
                    break
                elif cmd == 'charge_all':
                    self.set_mode(MODE_CHARGE)
                elif cmd == 'discharge_all':
                    self.set_mode(MODE_DISCHARGE)
                elif cmd == 'idle':
                    self.set_mode(MODE_IDLE)
                elif cmd == '':
                    continue
                else:
                    print("❌ Usage: charge_all | discharge_all | idle | quit")

            except KeyboardInterrupt:
                print(f"\n🛑 Reader for {self.station_name} stopped.")
                break
            except Exception as e:
                print(f"❌ Error: {e}")
                time.sleep(poll_interval)
