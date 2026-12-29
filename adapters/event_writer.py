"""Kafka's line-delimited verifiable client event stream."""

import json


class EventWriter:
    def __init__(self, path):
        self.path = path

    def __call__(self, name, **fields):
        line = json.dumps({"name": name, **fields})
        print(line, flush=True)
        if self.path is not None:
            with self.path.open("a") as events:
                events.write(line + "\n")
