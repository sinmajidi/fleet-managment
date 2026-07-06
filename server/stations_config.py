"""
Fleet Management - Station Registry
====================================
تعریف مرکزی 5 استیشن باطری. این فایل هم توسط run_agents.py (برای ست کردن
Environment Variable هر Edge Agent) و هم توسط backend_server.py (برای نمایش
اولیه استیشن‌ها در داشبورد قبل از رسیدن اولین دیتا) استفاده می‌شود.

پورت‌های Modbus دقیقاً باید با پروژه modbus_simulation یکی باشند.
"""

STATIONS = [
    {"id": 1, "name": "Berlin Station 1",    "city": "Berlin",     "modbus_port": 5021},
    {"id": 2, "name": "Berlin Station 2",    "city": "Berlin",     "modbus_port": 5022},
    {"id": 3, "name": "Hamburg Station 1",   "city": "Hamburg",    "modbus_port": 5024},
    {"id": 4, "name": "Hamburg Station 2",   "city": "Hamburg",    "modbus_port": 5025},
    {"id": 5, "name": "Nuernberg Station 1", "city": "Nuernberg",  "modbus_port": 5028},
]

NUM_BATTERIES = 20

# هر استیشن هر چند ثانیه دیتا می‌فرستد (باید با DATA_INTERVAL در edge_agent.py یکی باشد)
DATA_PUBLISH_INTERVAL = 3

# اگر برای این مدت (ثانیه) هیچ دیتایی از یک استیشن نرسد، در داشبورد آفلاین نشان داده می‌شود
STATION_OFFLINE_THRESHOLD = 12


def get_station(station_id: int):
    for s in STATIONS:
        if s["id"] == station_id:
            return s
    return None
