#!/usr/bin/python3

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Union


class DataStream(ABC):
    """Base class for data streams

    Methods
    -------
    process_batch(data_batch) -> str
        Process a batch of data and returns a report
    filter_data(data_batch, criteria = None) -> List[Any]
        Filter a batch of data
    get_stats() -> Dict[str, Union[str, int, float]]
        Returns the statistics of the data processor
    """

    def __init__(self, stream_id: str) -> None:
        """
        Parameters
        ----------
        stream_id : str
            The stream id
        """

        self.__stream_id: str = stream_id

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        """Process a batch of data and returns a report

        Parameters
        ----------
        data_bacth : List[Any]
            The batch data

        Returns
        -------
        str
            The report extracted from the data
        """

        ...

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Filter a batch of data

        Default filter: if criteria is not None, keep only matching strings

        Parameters
        ----------
        data_batch : List[Any]
            The data batch
        criteria : Optional[str]
            The criteria for filtering

        Returns
        -------
        List[Any]
            The filtered data
        """

        if criteria is None:
            return data_batch
        return [entry for entry in data_batch if criteria in entry]

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """Returns the statistics of the data processor

        Returns
        -------
        Dict[str, Union[str, int, float]]
            The statistics
        """

        return {"Stream ID": self.__stream_id}


class SensorStream(DataStream):
    """Specialized stream for sensor data

    Methods
    -------
    process_batch(data_batch) -> str
        Process a batch of data and returns a report
    filter_data(data_batch, criteria = None) -> List[Any]
        Filter a batch of data
    get_stats() -> Dict[str, Union[str, int, float]]
        Returns the statistics of the data processor
    """

    def process_batch(self, data_batch: List[Any]) -> str:
        """Process a batch of data and returns a report

        Parameters
        ----------
        data_bacth : List[Any]
            The batch data

        Returns
        -------
        str
            The report extracted from the data
        """

        data_batch = self.__convert_batch(data_batch)
        n_processed = 0
        n_temperature = 0
        t_temperature = 0
        for type, value in data_batch:
            n_processed += 1
            if type == "temp":
                n_temperature += 1
                t_temperature += value
        avg = "Unknown"
        if n_temperature > 0:
            avg = f"{(t_temperature / n_temperature):.1f}°C"
        return f"{n_processed} readings processed, avg temp: {avg}"

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Filter a batch of data

        Parameters
        ----------
        data_batch : List[Any]
            The data batch
        criteria : Optional[str]
            The criteria for filtering

        Returns
        -------
        List[Any]
            The filtered data
        """

        data_batch = self.__convert_batch(data_batch)
        if criteria is None or criteria not in ("high", "critical"):
            return data_batch
        limits = {
            "temp": {"high": 40, "critical": 60},
            "humidity": {"high": 60, "critical": 80},
            "pressure": {"high": 1500, "critical": 2000}
        }
        result = []
        for type, value in data_batch:
            if value >= limits[type][criteria]:
                result.append(f"{type}:{value}")
        return result

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """Returns the statistics of the data processor

        Returns
        -------
        Dict[str, Union[str, int, float]]
            The statistics
        """

        stats = super().get_stats()
        stats.update({"Type": "Environmental Data"})
        return stats

    def __convert_batch(self,
                        data_batch: List[Any]) -> List[tuple[str, float]]:
        result = []
        for entry in data_batch:
            if isinstance(entry, str):
                parts = entry.split(':')
                if len(parts) == 2:
                    try:
                        parts[1] = float(parts[1])
                        if parts[0] in ("temp", "humidity", "pressure"):
                            result.append((parts[0], parts[1]))
                    except Exception:
                        pass
        return result


class TransactionStream(DataStream):
    """Specialized stream for financial data

    Methods
    -------
    process_batch(data_batch) -> str
        Process a batch of data and returns a report
    filter_data(data_batch, criteria = None) -> List[Any]
        Filter a batch of data
    get_stats() -> Dict[str, Union[str, int, float]]
        Returns the statistics of the data processor
    """

    def process_batch(self, data_batch: List[Any]) -> str:
        """Process a batch of data and returns a report

        Parameters
        ----------
        data_bacth : List[Any]
            The batch data

        Returns
        -------
        str
            The report extracted from the data
        """

        data_batch = self.__convert_batch(data_batch)
        n_processed = 0
        flow = 0
        for type, value in data_batch:
            n_processed += 1
            flow += value * (1 if type == "buy" else -1)
        sign = '-' if flow < 0 else '+'
        return f"{n_processed} operations, net flow: {sign}{flow} units"

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """Filter a batch of data

        Parameters
        ----------
        data_batch : List[Any]
            The data batch
        criteria : Optional[str]
            The criteria for filtering

        Returns
        -------
        List[Any]
            The filtered data
        """

        data_batch = self.__convert_batch(data_batch)
        if criteria is None:
            return data_batch
        result = []
        for type, value in data_batch:
            if (criteria == "high" and value >= 50 or
                    criteria == "critical" and value >= 100):
                result.append(f"{type}:{value}")
        return result

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """Returns the statistics of the data processor

        Returns
        -------
        Dict[str, Union[str, int, float]]
            The statistics
        """

        stats = super().get_stats()
        stats.update({"Type": "Financial Data"})
        return stats

    def __convert_batch(self,
                        data_batch: List[Any]) -> List[tuple[str, float]]:
        result = []
        for entry in data_batch:
            if isinstance(entry, str):
                parts = entry.split(':')
                if len(parts) == 2:
                    try:
                        parts[1] = int(parts[1])
                        if parts[0] in ("buy", "sell"):
                            result.append((parts[0], parts[1]))
                    except Exception:
                        pass
        return result


class EventStream(DataStream):
    """Specialized stream for system events data

    Methods
    -------
    process_batch(data_batch) -> str
        Process a batch of data and returns a report
    get_stats() -> Dict[str, Union[str, int, float]]
        Returns the statistics of the data processor
    """

    def process_batch(self, data_batch: List[Any]) -> str:
        """Process a batch of data and returns a report

        Parameters
        ----------
        data_bacth : List[Any]
            The batch data

        Returns
        -------
        str
            The report extracted from the data
        """

        n_processed = 0
        n_errors = 0
        for entry in data_batch:
            if (isinstance(entry, str) and
                    entry in ("login", "logout", "error")):
                n_processed += 1
                n_errors += entry == "error"
        s = '' if n_errors == 1 else 's'
        return f"{n_processed} events, {n_errors} error{s} detected"

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """Returns the statistics of the data processor

        Returns
        -------
        Dict[str, Union[str, int, float]]
            The statistics
        """

        stats = super().get_stats()
        stats.update({"Type": "System Events"})
        return stats


class StreamProcessor:
    """Handler for multiple data streams

    Methods
    -------
    """

    def __init__(self) -> None:
        self.__batch_count: int = 0
        self.__streams: List[DataStream] = []

    def add_stream(self, stream: DataStream) -> None:
        """Add a new stream to handle

        Parameters
        ----------
        stream : DataStream
            The stream to handle
        """

        self.__streams.append(stream)

    def process_batch(self, data_batch: List[Any]) -> None:
        """Process a batch of data through all the handeled streams

        Parameters
        ----------
        data_batch : List[Any]
            The batch of data
        """

        self.__batch_count += 1
        print(f"Batch {self.__batch_count} Results:")
        for stream in self.__streams:
            type = stream.get_stats()["Type"]
            print(f"- {type}: {stream.process_batch(data_batch)}")

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> Dict[str, List[Any]]:
        """Filter a batch of data

        Parameters
        ----------
        data_batch : List[Any]
            The data batch
        criteria : Optional[str]
            The criteria for filtering

        Returns
        -------
        List[Any]
            The filtered data
        """

        result = {}
        for stream in self.__streams:
            type = stream.get_stats()["Type"]
            filtered = stream.filter_data(data_batch, criteria)
            if type in result:
                result[type] += filtered
            else:
                result[type] = filtered
        return result


def format_list(data: List[Any]) -> str:
    """Returns a well formatted string based on the content of the given list

    Parameters
    ----------
    data : List[Any]
        The list

    Returns
    -------
    str
        The formatted string
    """

    return f"[{', '.join([str(i) for i in data])}]"


def format_dict(data: Dict[Any, Any]) -> str:
    """Returns a well formatted string based on the content of the given
    dictionnary

    Parameters
    ----------
    data : Dict[Any, Any]
        The dictionnary

    Returns
    -------
    str
        The formatted string
    """

    return ", ".join([f"{key}: {value}" for key, value in data.items()])


if __name__ == "__main__":
    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===")
    print()

    data = [
        "temp:22.5",
        "humidity:65",
        "pressure:1013"
    ]
    print("Initializing Sensor Stream...")
    sensor = SensorStream("SENSOR_001")
    print(format_dict(sensor.get_stats()))
    print("Processing sensor batch:", format_list(data))
    print("Sensor analysis:", sensor.process_batch(data))
    print()

    data = [
        "buy:100",
        "sell:150",
        "buy:75"
    ]
    print("Initializing Transaction Stream...")
    transaction = TransactionStream("TRANS_001")
    print(format_dict(transaction.get_stats()))
    print("Processing transaction batch:", format_list(data))
    print("Transaction analysis:", transaction.process_batch(data))
    print()

    data = [
        "login",
        "error",
        "logout"
    ]
    print("Initializing Event Stream...")
    event = EventStream("EVENT_001")
    print(format_dict(event.get_stats()))
    print("Processing event batch:", format_list(data))
    print("Event analysis:", event.process_batch(data))
    print()

    data = [
        "temp:12",
        "buy:73",
        "login",
        "sell:42",
        "temp:24",
        "sell:21",
        "error",
        "buy:121",
        "logout"
    ]
    print("=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...")
    print()
    processor = StreamProcessor()
    processor.add_stream(sensor)
    processor.add_stream(transaction)
    processor.add_stream(event)
    processor.process_batch(data)
    print()

    data = [
        "temp:62",
        "sell:2000",
        "temp:25",
        "login",
        "humidity:99",
        "buy:10",
        "error"
    ]
    print("Stream filtering active: High-priority data only")
    result = processor.filter_data(data, "critical")
    n_sensor = (len(result["Environmental Data"])
                if "Environmental Data" in result else 0)
    n_transaction = (len(result["Financial Data"])
                     if "Financial Data" in result else 0)
    print(f"Filtered results: {n_sensor} critical sensor alerts,",
          f"{n_transaction} large transaction")

    print()
    print("All streams processed successfully. Nexus throughput optimal.")
