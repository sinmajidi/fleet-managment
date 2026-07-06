from reader_base import BatteryReader

if __name__ == "__main__":
    reader = BatteryReader(
        station_name="Hamburg Station 1",
        station_id=3,
        port=5024
    )
    reader.run()