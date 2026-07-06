from reader_base import BatteryReader

if __name__ == "__main__":
    reader = BatteryReader(
        station_name="Nuernberg Station 1",
        station_id=5,
        port=5028
    )
    reader.run()