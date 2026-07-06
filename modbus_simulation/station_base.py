"""
Station Simulator (Modbus TCP Server)
======================================
هر باتری با ۳ رجیستر نمایش داده می‌شود:
    [0] دما  x10  (مثلا 235 یعنی 23.5 درجه)
    [1] درصد شارژ (0..100)
    [2] وضعیت آنلاین/آفلاین باتری (1 = آنلاین, 0 = آفلاین)

بعد از رجیسترهای همه‌ی باتری‌ها یک رجیستر "کنترل" اضافه شده که Edge Agent
با نوشتن روی آن می‌تواند حالت کل استیشن را عوض کند:
    0 = بی‌کار (رفتار تصادفی عادی)
    1 = شارژ همه باتری‌ها
    2 = دشارژ همه باتری‌ها

هر باتری هم به‌صورت تصادفی و مستقل ممکن است "آفلاین" شود (شبیه‌سازی قطعی
سنسور/ارتباط) و بعد از مدتی خودش برگردد آنلاین. وقتی باتری آفلاین است مقدار
آخرش فریز می‌شود و فقط فلگ آنلاین/آفلاین صفر می‌شود.
"""

import random
import threading
import time
from pymodbus.datastore import (
    ModbusSequentialDataBlock,
    ModbusSlaveContext,
    ModbusServerContext,
)
from pymodbus.server import StartTcpServer

REGISTERS_PER_BATTERY = 3  # temp, charge, online

# حالت‌های کنترل
MODE_IDLE = 0
MODE_CHARGE = 1
MODE_DISCHARGE = 2

# احتمال آفلاین شدن یک باتری در هر تیک (~هر ۲ ثانیه)
BATTERY_DROP_PROBABILITY = 0.003
# احتمال برگشتن یک باتری آفلاین به حالت آنلاین در هر تیک
BATTERY_RECOVER_PROBABILITY = 0.05


class StationSimulator:
    def __init__(self, station_id, station_name, city, port, num_batteries=20):
        self.station_id = station_id
        self.station_name = station_name
        self.city = city
        self.port = port
        self.num_batteries = num_batteries

        self.control_addr = num_batteries * REGISTERS_PER_BATTERY
        self.total_registers = self.control_addr + 1

        self.batteries = []       # هر باتری: [دما, شارژ]
        self.battery_online = []  # هر باتری: True/False
        self.mode = MODE_IDLE

        for _ in range(num_batteries):
            temp = random.uniform(20.0, 35.0)
            charge = random.uniform(50.0, 100.0)
            self.batteries.append([temp, charge])
            self.battery_online.append(True)

        self.data = [0] * self.total_registers
        self.update_data_block()

        self.store = ModbusSlaveContext(
            hr=ModbusSequentialDataBlock(0, self.data)
        )
        self.context = ModbusServerContext(slaves=self.store, single=True)

    def update_data_block(self):
        for i, (temp, charge) in enumerate(self.batteries):
            base = i * REGISTERS_PER_BATTERY
            self.data[base] = int(temp * 10)
            self.data[base + 1] = int(charge)
            self.data[base + 2] = 1 if self.battery_online[i] else 0
        self.data[self.control_addr] = self.mode

    def sync_control_mode(self):
        """می‌خونه ببینه Edge Agent مقدار رجیستر کنترل رو عوض کرده یا نه."""
        try:
            values = self.store.getValues(3, self.control_addr, count=1)
            if values:
                mode = values[0]
                if mode in (MODE_IDLE, MODE_CHARGE, MODE_DISCHARGE):
                    self.mode = mode
        except Exception:
            pass

    def update_batteries(self):
        while True:
            self.sync_control_mode()

            for i in range(self.num_batteries):
                # آفلاین/آنلاین شدن تصادفی باتری
                if self.battery_online[i]:
                    if random.random() < BATTERY_DROP_PROBABILITY:
                        self.battery_online[i] = False
                else:
                    if random.random() < BATTERY_RECOVER_PROBABILITY:
                        self.battery_online[i] = True

                if not self.battery_online[i]:
                    continue  # مقدار قبلی فریز می‌مونه

                temp, charge = self.batteries[i]

                if self.mode == MODE_CHARGE:
                    charge += random.uniform(0.3, 1.0)
                    temp += random.uniform(0.0, 0.3)
                elif self.mode == MODE_DISCHARGE:
                    charge -= random.uniform(0.3, 1.0)
                    temp += random.uniform(0.0, 0.2)
                else:
                    temp += random.uniform(-0.2, 0.2)
                    charge += random.uniform(-0.5, 0.3)

                temp = max(15.0, min(55.0, temp))
                charge = max(0.0, min(100.0, charge))
                self.batteries[i] = [temp, charge]

            self.update_data_block()
            self.store.setValues(3, 0, self.data)
            time.sleep(2)

    def run(self):
        update_thread = threading.Thread(target=self.update_batteries, daemon=True)
        update_thread.start()

        print(f"🚀 {self.station_name} ({self.city}) started on port {self.port}")
        print(f"   📍 {self.num_batteries} batteries | control register @ {self.control_addr}")
        print("=" * 50)

        try:
            StartTcpServer(context=self.context, address=("127.0.0.1", self.port))
        except KeyboardInterrupt:
            print(f"\n🛑 {self.station_name} stopped.")
