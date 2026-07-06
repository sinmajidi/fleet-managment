from reader_base import BatteryReader

if __name__ == "__main__":
    reader = BatteryReader(
        station_name="Berlin Station 2",
        station_id=2,
        port=5022
    )
    reader.run()