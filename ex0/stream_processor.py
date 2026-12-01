#!/usr/bin/python3

from abc import ABC, abstractmethod
from typing import Any, Dict, List


class DataProcessor(ABC):
    """Base class for data processors

    Methods
    -------
    process(data) -> str
        Process the data and return result string
    validate(data) -> bool
        Validate if data is appropriate for this processor
    format_output(result) -> str
        Format the output string
    """

    @abstractmethod
    def process(self, data: Any) -> str:
        """Process the data and return result string

        Parameters
        ----------
        data : Any
            The data to process
        """

        ...

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Validate if data is appropriate for this processor

        Parameters
        ----------
        data : Any
            The data to validate
        """

        ...

    def format_output(self, result: str) -> str:
        """Format the output string

        Parameters
        ----------
        result : str
            The result obtained
        """

        return f"Processed {result}"


class NumericProcessor(DataProcessor):
    """The class to process number data

    Methods
    -------
    process(data) -> str
        Process the data and return result string
    validate(data) -> bool
        Validate if data is appropriate for this processor
    """

    def process(self, data: List[int]) -> str:
        """Process the data and return result string

        Parameters
        ----------
        data : List[int]
            The data to process
        """

        length = len(data)
        total = sum(data)
        average = total / length
        return self.format_output(f"{length} numeric values, sum={total}, "
                                  + f"avg={average}")

    def validate(self, data: List[int]) -> bool:
        """Validate if data is appropriate for this processor

        Parameters
        ----------
        data : List[int]
            The data to validate
        """

        try:
            for n in data:
                3 / n
                if str(n) != str(int(n)):
                    return False
            return True
        except Exception:
            return False


class TextProcessor(DataProcessor):
    """The class to process text data

    Methods
    -------
    process(data) -> str
        Process the data and return result string
    validate(data) -> bool
        Validate if data is appropriate for this processor
    """

    def process(self, data: str) -> str:
        """Process the data and return result string

        Parameters
        ----------
        data : str
            The data to process
        """

        length = len(data)
        words = len(data.split(' '))
        return self.format_output(f"text: {length} characters, {words} words")

    def validate(self, data: str) -> bool:
        """Validate if data is appropriate for this processor

        Parameters
        ----------
        data : str
            The data to validate
        """

        try:
            if str(data) != data:
                return False
            return True
        except Exception:
            return False


class LogProcessor(DataProcessor):
    """The class to process log data

    Methods
    -------
    process(data) -> str
        Process the data and return result string
    validate(data) -> bool
        Validate if data is appropriate for this processor
    format_output(result) -> str
        Format the output string
    """

    def process(self, data: str) -> str:
        """Process the data and return result string

        Parameters
        ----------
        data : str
            The data to process
        """

        parts = data.split(':')
        parts[1] = parts[1].strip()
        if parts[0] in ("ERROR", "WARN"):
            type = "ALERT"
        else:
            type = parts[0]
        return self.format_output(f"[{type}] {parts[0]} level detected: "
                                  + parts[1])

    def validate(self, data: str) -> bool:
        """Validate if data is appropriate for this processor

        Parameters
        ----------
        data : str
            The data to validate
        """

        try:
            parts = data.split(':')
            if len(parts) != 2:
                return False
            if not parts[0] in ("ERROR", "INFO", "WARN"):
                return False
            return True
        except Exception:
            return False

    def format_output(self, result: str) -> str:
        """Format the output string

        Parameters
        ----------
        result : str
            The result obtained
        """

        return result


if __name__ == "__main__":
    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===")
    print()

    collection: Dict[str, tuple[DataProcessor.__class__, str]] = {
        "Numeric": (NumericProcessor, ''),
        "Text": (TextProcessor, '"'),
        "Log": (LogProcessor, '"')
    }
    data0: List[tuple[str, Any]] = [
        ("Numeric", [1, 2, 3, 4, 5]),
        ("Text", "Hello Nexus World"),
        ("Log", "ERROR: Connection timeout")
    ]
    data1: List[tuple[DataProcessor.__class__, Any]] = [
        (NumericProcessor, [1, 2, 3]),
        (TextProcessor, "Hello world!"),
        (LogProcessor, "INFO: System ready")
    ]

    for entry in data0:
        type, value = entry
        if type not in collection:
            print(f"Error: Invalid processor type '{type}'")
            print()
        else:
            processor_class, enclosing = collection[type]
            print(f"Initializing {type} Processor...")
            processor = processor_class()
            print(f"Processing data: {enclosing}{value}{enclosing}")
            if processor.validate(value):
                print(f"Validation: {type} data verified")
                print(f"Output: {processor.process(value)}")
            else:
                print(f"Validation: {type} data invalid")
            print()

    print("=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface...")
    id = 1
    for entry in data1:
        processor, value = entry
        print(f"Result {id}: {processor().process(value)}")
        id += 1
    print()

    print("Foundation systems online. Nexus ready for advanced streams.")
