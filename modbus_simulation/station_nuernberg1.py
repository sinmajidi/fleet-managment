from station_base import StationSimulator

if __name__ == "__main__":
    simulator = StationSimulator(
        station_id=5,
        station_name="Nuernberg Station 1",
        city="Nuernberg",
        port=5028
    )
    simulator.run()