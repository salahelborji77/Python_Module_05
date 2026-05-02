from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.result: list[str] = []

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        if not self.result:
            raise ValueError("ingest didnt process any data.")
        size = len(self.result)
        result = "#".join(self.result)
        return (size, result)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, int) or isinstance(data, float):
            return True
        if isinstance(data, list):
            if all([isinstance(d, int)
                    or isinstance(d, float) for d in data]):
                return True
            else:
                return False
        else:
            return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Impropre numeric data")
        print(f"Processing data: {data}")
        if not isinstance(data, list):
            self.result = [str(data)]
        else:
            self.result = [str(d) for d in data]


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            if all([isinstance(i, str) for i in data]):
                return True
            else:
                return False
        else:
            return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Impropre text data")
        print(f"Processing data: {data}")
        if not isinstance(data, list):
            self.result = [data]
        else:
            self.result = data


class LogProcessor(DataProcessor):
    def is_valid_dict(self, data: Any) -> bool:
        return all(isinstance(v, str) for v in data.values())

    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            if len(data) == 0:
                return self.is_valid_dict(data)
        if isinstance(data, list):
            if all([isinstance(v, dict)
                    and self.is_valid_dict(v) for v in data]):
                return True
            else:
                return False
        else:
            return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Impropre text data")
        print(f"Processing data: {data}")
        if isinstance(data, dict):
            self.result = [str(data)]
        else:
            self.result = [str(d) for d in data]


def process_data(data: Any, obj: DataProcessor, data_type: str) -> None:
    obj.ingest(data)
    extract, result = obj.output()
    print(f"Extracting {extract} values:")
    count = 0
    for item in result.split("#"):
        if data_type == "Log":
            level_s, msg_s = item.split(",")
            level = level_s.split(":")[-1].strip()
            msg = msg_s.split(":")[-1].strip().split("}")[0]
            print(f"Log entry {count}: {level}: {msg}")
        else:
            print(f"{data_type} value {count}: {item}")
        count += 1


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")
    print("Testing Numeric Processor...")
    try:
        process_num = NumericProcessor()
        print(f"Trying to validate input '42': {process_num.validate(42)}")
        print("Trying to validate input 'Hello': "
              f"{process_num.validate('Hello')}")
        print("Test invalid ingestion of"
              " string 'foo' without prior validation:")
        process_num.ingest('foo')
    except ValueError as err:
        print(f"Got an execption: {err}")
    try:
        process_num = NumericProcessor()
        process_data([1, 2, 3], process_num, "Numeric")
    except ValueError as err:
        print(f"Got an execption: {err}")

    print("\nTesting Text Processor...")
    try:
        process_text = TextProcessor()
        print(f"Trying to validate input '42': {process_text.validate(42)}")
        process_data(["Hello", "Nexus", "World"], process_text, "Text")
    except ValueError as err:
        print(f"Got execption: {err}")
    print("\nTesting Log Processor...")
    try:
        process_log = LogProcessor()
        data_log = [
            {"log_level": "NOTICE", "log_message": "Connection to server"},
            {"log_level": "ERROR", "log_message": "Unauthorized access!!"}
        ]
        print("Trying to validate input 'Hello': "
              f"{process_log.validate('hello')}")
        process_data(data_log, process_log, "Log")
    except ValueError as err:
        print(f"Get execption: {err}")


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        print(f"erreur {err}")
