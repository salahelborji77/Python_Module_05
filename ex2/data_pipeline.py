from typing import Protocol, Any, List, Tuple
from abc import ABC, abstractmethod


class ExportPlugin(Protocol):
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        pass


class CSVExportPlugin:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        dict_pro: dict[str, list[Any]] = {
            "numeric": [],
            "text": [],
            "log": []
        }
        for _, res in data:
            if res[0] != "{":
                if res.split("#")[0].split(".")[0].isdigit():
                    dict_pro["numeric"].append(res.replace("#", ","))
                else:
                    dict_pro["text"].append(res.replace("#", ","))
            else:
                for dict_res in res.split("#"):
                    s_level, s_msg = dict_res.split(',')
                    level = s_level.split(":")[-1].strip()
                    msg = s_msg.split(":")[-1][:-1].strip()
                    dict_pro["log"].append(f"{level} : {msg}")

        for key in dict_pro:
            print("CSV Output:")
            print(",".join(dict_pro[key]))


class JSONExportPlugin:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        dict_pro: dict[str, list[Any]] = {
            "numeric": [],
            "text": [],
            "log": []
        }
        count_num = 0
        count_text = 0
        count_log = 0
        for _, res in data:
            if res[0] != "{":
                if res.split("#")[0].split(".")[0].isdigit():
                    for value in res.split("#"):
                        count_num += 1
                        dict_pro["numeric"].append(
                            {f"item_{count_num}": value})
                else:
                    for value in res.split("#"):
                        count_text += 1
                        dict_pro["text"].append({f"item_{count_text}": value})
            else:
                for dict_res in res.split("#"):
                    s_level, s_msg = dict_res.split(',')
                    level = s_level.split(":")[-1].strip()
                    msg = s_msg.split(":")[-1][:-1].strip()
                    value = f"{level} : {msg}"
                    count_log += 1
                    dict_pro["log"].append({f"iteam_{count_log}": value})

        for key in dict_pro:
            print("JSON Output:")
            count = 1
            for key_res in dict_pro[key]:
                end = ', ' if count < len(dict_pro[key]) else "\n"
                print(key_res, end=end)
                count += 1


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
            print("DataStream - error can't processus "
                  f"element in stream: {err}")
        print()

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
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
            extract, _ = self.processes[index].output()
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
                dict_stats['text']['reminig'] += 1
                dict_stats['log']['reminig'] += 1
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

        if self.errors:
            print("Registering other data processors")
            print("Send the same batch again")

    def output_pipline(self, nb: int, plugin: ExportPlugin) -> None:
        if len(self.valid_data) == 0:
            raise ValueError("No processor found, no data")
        if len(self.valid_data) < nb:
            raise ValueError("Not enougth data")
        valid_d = self.valid_data[:nb]
        res = []
        for data, i in valid_d:
            if NumericProcessor().validate(data):
                mg = NumericProcessor()
                mg.ingest(data)
                res.append(mg.output())
            if TextProcessor().validate(data):
                mg_txt = TextProcessor()
                mg_txt.ingest(data)
                res.append(mg_txt.output())
            if LogProcessor().validate(data):
                mg_log = LogProcessor()
                mg_log.ingest(data)
                res.append(mg_log.output())
        plugin.process_output(res)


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
        text_processus = TextProcessor()
        log_processus = LogProcessor()
        print("Registering Processors")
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
        print(f"\nSend first batch of data on stream: {data_pro}")
        manager.process_stream(data_pro)
        manager.print_processors_stats()
        csv = CSVExportPlugin()
        manager.output_pipline(5, csv)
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
                {"log_level": "INFO", "log_message": "User wil is connected"}
            ],
            42,
            ["Hi", "five"]
        ]
        manager.process_stream(data_pro)
        manager.print_processors_stats()
    except ValueError as err:
        print(f"{err}\n")
    try:
        num_processus = NumericProcessor()
        text_processus = TextProcessor()
        log_processus = LogProcessor()
        manager = DataStream()
        data_pro = [
            21,
            ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
            [
                {'log_level': 'ERROR', 'log_message': '500 server crash'},
                {'log_level': 'NOTICE',
                    'log_message': 'Certificate expires in 10 days'}
            ],
            [32, 42, 64, 84, 128, 168],
            'World hello'
            ]
        print(f"\nSend another batch of data: {data_pro}")
        manager.register_processor(num_processus)
        manager.register_processor(text_processus)
        manager.register_processor(log_processus)
        manager.process_stream(data_pro)
        manager.print_processors_stats()
        jsn = JSONExportPlugin()
        manager.output_pipline(5, jsn)
        print()
        manager.print_processors_stats()
    except ValueError as err:
        print(f"{err}\n")


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        print(f"erreur {err}")
