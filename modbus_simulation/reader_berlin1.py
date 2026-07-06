from reader_base import BatteryReader

if __name__ == "__main__":
    reader = BatteryReader(
        station_name="Berlin Station 1",
        station_id=1,
        port=5021
    )
    reader.run()