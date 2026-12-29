"""Collect upstream Ducktape contexts in the Linux test image, without running tests."""

import argparse
import importlib.metadata
import hashlib
import inspect
import json
import logging
from pathlib import Path
import subprocess
import sys

from ducktape.tests.loader import TestLoader


class CollectionLog(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.errors = []

    def emit(self, record):
        print(self.format(record), file=sys.stderr)
        if record.levelno >= logging.ERROR:
            self.errors.append(record.getMessage())


def collect(root):
    logger = logging.getLogger("inventory")
    handler = CollectionLog()
    logger.addHandler(handler)
    loader = TestLoader(None, logger)
    contexts = loader.load([str(root)])
    if handler.errors:
        raise RuntimeError(f"Ducktape reported collection errors: {handler.errors}")

    # Independently exercise the public CLI and compare every context, including
    # parameterization and cluster spec. The structured API supplies the data.
    cli = subprocess.run(["ducktape", "--collect-only", "--collect-num-nodes", str(root)],
                         text=True, capture_output=True, check=True)
    print(cli.stderr, file=sys.stderr, end="")
    cli_contexts = [line.strip() for line in cli.stdout.splitlines()
                    if line.strip().startswith("<module=")]
    if sorted(cli_contexts) != sorted(map(repr, contexts)):
        raise RuntimeError("Structured Ducktape collection differs from --collect-only")

    cases = []
    for context in contexts:
        relative = Path(context.file).relative_to(root)
        area = relative.parts[0]
        # Preserve the existing runner's relative symbols for main system tests.
        path = relative.relative_to("tests").as_posix() if area == "tests" else relative.as_posix()
        parameters = context.injected_args or {}
        defaults = {name: parameter.default for name, parameter in inspect.signature(context.function).parameters.items()
                    if parameter.default is not inspect.Parameter.empty}
        effective = {**defaults, **parameters}
        source = inspect.unwrap(context.function)
        cases.append({
            "upstream_test_id": context.test_id,
            "symbol": f"{path}::{context.cls_name}.{context.function_name}",
            "suite_area": area,
            "test_file": (Path("tests/kafkatest") / relative).as_posix(),
            "test_module_sha256": hashlib.sha256(Path(context.file).read_bytes()).hexdigest(),
            "test_source_sha256": hashlib.sha256(inspect.getsource(source).encode()).hexdigest(),
            "parameters": context.injected_args,
            "effective_parameters": effective,
            "tuple_parameters": sorted(name for name, value in parameters.items() if isinstance(value, tuple)),
            "source_file": Path(inspect.getsourcefile(source)).relative_to(root.parent.parent).as_posix(),
            "source_line": inspect.getsourcelines(source)[1],
            "cluster_spec": json.loads(str(context.expected_cluster_spec))
                            if context.expected_cluster_spec is not None else None,
            "workers": context.expected_num_nodes,
            "ignored": context.ignore,
            "description": context.description.strip(),
        })
    files = sorted(Path(file).relative_to(root).as_posix()
                   for file in loader._find_test_files(str(root)))
    populated = {str(Path(case["test_file"]).relative_to("tests/kafkatest")) for case in cases}
    tests_root = root.parent
    other = {
        "trogdor_task_specs": sorted(path.relative_to(tests_root).as_posix() for path in (tests_root / "spec").glob("*.json")),
        "python_unit_checks": sorted(path.relative_to(tests_root).as_posix() for path in (tests_root / "unit").rglob("*.py")
                                     if path.name != "__init__.py"),
    }
    return {
        "other_test_assets": other,
        "ducktape_version": importlib.metadata.version("ducktape"),
        "scope": "tests/kafkatest",
        "cli_verified_count": len(cli_contexts),
        "files_without_cases": sorted(set(files) - populated),
        "cases": cases,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(json.dumps(collect(args.root), indent=2))
