from station_base import StationSimulator

if __name__ == "__main__":
    simulator = StationSimulator(
        station_id=4,
        station_name="Hamburg Station 2",
        city="Hamburg",
        port=5025
    )
    simulator.run()