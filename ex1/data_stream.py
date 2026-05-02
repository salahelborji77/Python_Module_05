from abc import ABC, abstractmethod
from typing import Any, List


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
            raise ValueError("ingest not process any data.")
        size = len(self.result)
        result = "#".join(self.result)
        return (size, result)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, int) or isinstance(data, float):
            return True
        if isinstance(data, list):
            is_valid = all([isinstance(d, int)
                            or isinstance(d, float) for d in data])
            return is_valid
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Impropre numeric data")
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
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Impropre text data")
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
            return all([isinstance(v, dict)
                        and self.is_valid_dict(v) for v in data])
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Impropre text data")
        if isinstance(data, dict):
            self.result = [str(data)]
        else:
            self.result = [str(d) for d in data]


class DataStream:
    def __init__(self) -> None:
        self.processes: list[DataProcessor] = []
        self.valid_data: list[tuple[Any, int]] = []
        self.errors: list[Any] = []

    def register_processor(self, proc: DataProcessor) -> None:
        if isinstance(proc, NumericProcessor):
            self.processes.append(proc)
        if isinstance(proc, TextProcessor):
            self.processes.append(proc)
        if isinstance(proc, LogProcessor):
            self.processes.append(proc)

    def process_stream(self, stream: List[Any]) -> None:
        if not isinstance(stream, list):
            raise ValueError("Invalid stream.")
        if len(stream) == 0:
            raise ValueError("No processor found, no data.")
        for data in stream:
            valid = []
            i = 0
            c = 0
            for proc in self.processes:
                value = proc.validate(data)
                valid.append(value)
                if value:
                    c = i
                i += 1
            if not any(valid):
                self.errors.append(data)
            else:
                self.valid_data.append((data, c))

        for err in self.errors:
            print("DataStream - error can't processus element in stream: "
                  f"{err}")

    def print_processors_stats(self) -> None:
        print("=== DataStream statistics ===")
        if len(self.processes) == 0:
            raise ValueError("No processor found, no data.")
        dict_consume = {
            "numeric": 0,
            "text": 0,
            "log": 0
        }
        dict_stats = {
            "numeric": {
                "totale": 0,
                "reminig": 0
            },
            "text": {
                "totale": 0,
                "reminig": 0
            },
            "log": {
                "totale": 0,
                "reminig": 0
            }
        }
        for data, index in self.valid_data:
            self.processes[index].ingest(data)
            extract, hell = self.processes[index].output()
            if isinstance(self.processes[index], NumericProcessor):
                dict_stats["numeric"]["totale"] += extract
                dict_consume["numeric"] += 1
                dict_stats["text"]["reminig"] += 1
                dict_stats["log"]["reminig"] += 1
            if isinstance(self.processes[index], TextProcessor):
                dict_stats["text"]["totale"] += extract
                dict_consume["text"] += 1
                dict_stats["numeric"]["reminig"] += 1
                dict_stats["log"]["reminig"] += 1
            if isinstance(self.processes[index], LogProcessor):
                dict_stats["log"]["totale"] += extract
                dict_consume["log"] += 1
                dict_stats["numeric"]["reminig"] += 1
                dict_stats["text"]["reminig"] += 1

        for err in self.errors:
            if NumericProcessor().validate(err):
                dict_stats['log']['reminig'] += 1
                dict_stats['text']['reminig'] += 1
            if TextProcessor().validate(err):
                dict_stats['numeric']['reminig'] += 1
                dict_stats['log']['reminig'] += 1
            if LogProcessor().validate(err):
                dict_stats['text']['reminig'] += 1
                dict_stats['numeric']['reminig'] += 1

        for dict_proc in dict_stats:
            if dict_stats[dict_proc]["totale"] == 0:
                continue
            totale = dict_stats[dict_proc]["totale"]
            reminig = dict_stats[dict_proc]['reminig']
            print(f"{dict_proc.capitalize()} Processor: totale {totale}"
                  f" items proccessed, remaining {reminig} on processor")
        print()

        if self.errors:
            print("Registering other data processors")
            print("Send the same batch again")


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")
    manager = DataStream()
    print("Initialize Data Stream...")
    try:
        manager.print_processors_stats()
    except ValueError as err:
        print(f"{err}\n")
    try:
        num_processus = NumericProcessor()
        print("Registering Numeric Processor")
        manager.register_processor(num_processus)
        data_pro = [
            "Hello World",
            [3.14, -1, 2.71],
            [
                {"log_level": "WARNING",
                 "log_message": "Telnet acess! Use ssh instead"},
                {"log_level": "INFO", "log_message": "User wil is connected "}
            ],
            42,
            ["Hi", "five"]
        ]
        print(f"\nSend first batch of data on stream: {data_pro}")
        manager.process_stream(data_pro)
        manager.print_processors_stats()
    except ValueError as err:
        print(f"{err}\n")

    try:
        num_processus = NumericProcessor()
        text_processus = TextProcessor()
        log_processus = LogProcessor()
        manager = DataStream()
        manager.register_processor(num_processus)
        manager.register_processor(text_processus)
        manager.register_processor(log_processus)
        data_pro = [
            "Hello World",
            [3.14, -1, 2.71],
            [
                {"log_level": "WARNING",
                 "log_message": "Telnet acess! Use ssh instead"},
                {"log_level": "INFO", "log_message": "User wil is connected "}
            ],
            42,
            ["Hi", "five"]
        ]
        manager.process_stream(data_pro)
        manager.print_processors_stats()
    except ValueError as err:
        print(f"{err}\n")
    try:
        print("Consume same elements from data"
              " processors Numeric 3, Text 2, Log 1")
        num_processus = NumericProcessor()
        text_processus = TextProcessor()
        log_processus = LogProcessor()
        manager = DataStream()
        manager.register_processor(num_processus)
        manager.register_processor(text_processus)
        manager.register_processor(log_processus)
        data_pro = [
            "Hello World",
            [3.14, -1],
            [
                {"log_level": "WARNING",
                 "log_message": "Telnet acess! Use ssh instead"},
            ],
        ]
        manager.process_stream(data_pro)
        manager.print_processors_stats()
    except ValueError as err:
        print(f"{err}\n")


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        print(f"erreur {err}")
