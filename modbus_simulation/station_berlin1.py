from station_base import StationSimulator

if __name__ == "__main__":
    simulator = StationSimulator(
        station_id=1,
        station_name="Berlin Station 1",
        city="Berlin",
        port=5021
    )
    simulator.run()