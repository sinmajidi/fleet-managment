from station_base import StationSimulator

if __name__ == "__main__":
    simulator = StationSimulator(
        station_id=3,
        station_name="Hamburg Station 1",
        city="Hamburg",
        port=5024
    )
    simulator.run()