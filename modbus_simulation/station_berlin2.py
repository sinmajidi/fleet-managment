from station_base import StationSimulator

if __name__ == "__main__":
    simulator = StationSimulator(
        station_id=2,
        station_name="Berlin Station 2",
        city="Berlin",
        port=5022
    )
    simulator.run()