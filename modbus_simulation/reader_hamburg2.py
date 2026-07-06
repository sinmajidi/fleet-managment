from reader_base import BatteryReader

if __name__ == "__main__":
    reader = BatteryReader(
        station_name="Hamburg Station 2",
        station_id=4,
        port=5025
    )
    reader.run()