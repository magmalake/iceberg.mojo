#!/usr/bin/env python3
"""PyIceberg oracle for the metadata tables (`iceberg.inspect`).

For every fixture table, runs PyIceberg's ``table.inspect.<name>()`` for
``snapshots``, ``history``, ``refs``, ``metadata_log_entries``, ``manifests``
and ``files`` and writes ``tests/fixtures/<table>/oracle/inspect_<name>.json``:

    {"table": "<table>", "name": "<name>",
     "columns": [{"name": ..., "type": str(pyarrow type), "nullable": bool,
                  "cells": ["<cell as compact JSON>", ...]}, ...]}

Each cell is rendered the way ``iceberg.inspect.cell_json`` renders one of
ours, so the Mojo test compares column by column, cell by cell, as text:

* a timestamp is its integer value in the column's unit, a date its day number;
* binary is lower-case hex in a string;
* a map is ``[[key, value], ...]`` in the array's own order, a list an array,
  a struct an object in field order, a dictionary-encoded value its value.

The table is opened with ``StaticTable.from_metadata`` at the location the
fixtures were *generated* at (tests/fixtures/WAREHOUSE_ROOT.txt), through a
FileIO that redirects that prefix to ``tests/fixtures`` — so every path in the
output is the one recorded in the metadata, exactly as the Mojo side sees it
with ``FileIO.rebase``.

``files`` drops ``readable_metrics``: iceberg.inspect does not produce it yet.
PyIceberg 0.11.1 builds it anyway, and on ``evolved`` it raises: a bound
written while ``cnt`` was an ``int`` is 4 bytes, and it decodes it as the
current ``long``. ``from_bytes`` is therefore wrapped, inside the inspect
module only, to give ``None`` where it cannot decode — which touches nothing
but ``readable_metrics`` (``manifests`` decodes partition bounds, which are
never promoted), and that column is dropped.

Usage: oracle_inspect.py <fixtures-dir>
"""

from __future__ import annotations

import datetime
import json
import os
import sys

import pyarrow as pa
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.serializers import FromInputFile
import pyiceberg.table.inspect as inspect_module
from pyiceberg.table import StaticTable

_from_bytes = inspect_module.from_bytes


def _lenient_from_bytes(primitive_type, b):
    try:
        return _from_bytes(primitive_type, b)
    except Exception:
        return None


inspect_module.from_bytes = _lenient_from_bytes

NAMES = ["snapshots", "history", "refs", "metadata_log_entries", "manifests", "files"]
SKIPPED_COLUMNS = {"files": {"readable_metrics"}}


class RebasedIO(PyArrowFileIO):
    """A local FileIO that reads `prefix/...` from `target/...`."""

    def __init__(self, prefix: str, target: str):
        super().__init__()
        self.prefix = prefix
        self.target = target

    def _rebase(self, location: str) -> str:
        if location.startswith(self.prefix):
            return self.target + location[len(self.prefix):]
        return location

    def new_input(self, location: str):
        return super().new_input(self._rebase(location))

    def new_output(self, location: str):
        raise RuntimeError("the oracle never writes: " + location)


def cell(value, t: pa.DataType):
    if value is None:
        return None
    if pa.types.is_dictionary(t):
        return cell(value, t.value_type)
    if pa.types.is_timestamp(t):
        # as_py() on a naive timestamp column yields a naive datetime in UTC.
        epoch = datetime.datetime(1970, 1, 1)
        delta = value.replace(tzinfo=None) - epoch
        micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
        per = {"s": 1_000_000, "ms": 1000, "us": 1, "ns": None}[t.unit]
        return micros // per
    if pa.types.is_date32(t):
        return (value - datetime.date(1970, 1, 1)).days
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_fixed_size_binary(t):
        return value.hex()
    if pa.types.is_map(t):
        return [[cell(k, t.key_type), cell(v, t.item_type)] for k, v in value]
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return [cell(v, t.value_type) for v in value]
    if pa.types.is_struct(t):
        return {f.name: cell(value.get(f.name), f.type) for f in t}
    return value


def render(table: pa.Table, skip: set[str]) -> list[dict]:
    columns = []
    for field in table.schema:
        if field.name in skip:
            continue
        values = table.column(field.name).to_pylist()
        columns.append(
            {
                "name": field.name,
                "type": str(field.type),
                "nullable": field.nullable,
                "cells": [
                    json.dumps(cell(v, field.type), separators=(",", ":"), ensure_ascii=False)
                    for v in values
                ],
            }
        )
    return columns


def main() -> None:
    fixtures = os.path.abspath(sys.argv[1])
    with open(os.path.join(fixtures, "WAREHOUSE_ROOT.txt")) as f:
        root = f.read().strip().split("=", 1)[1]
    prefix = "file://" + root
    with open(os.path.join(fixtures, "index.json")) as f:
        index = json.load(f)
    io = RebasedIO(prefix, fixtures)
    for table_name in sorted(index):
        current = index[table_name]["current_metadata"]
        location = f"{prefix}/{table_name}/metadata/{current}"
        metadata = FromInputFile.table_metadata(io.new_input(location))
        # What StaticTable.from_metadata does, with our FileIO in place of the
        # one it would load for a location that no longer exists.
        table = StaticTable(
            identifier=("static-table", location),
            metadata_location=location,
            metadata=metadata,
            io=io,
            catalog=NoopCatalog("NoopCatalog"),
        )
        for name in NAMES:
            result = getattr(table.inspect, name)()
            out = {
                "table": table_name,
                "name": name,
                "columns": render(result, SKIPPED_COLUMNS.get(name, set())),
            }
            path = os.path.join(fixtures, table_name, "oracle", f"inspect_{name}.json")
            with open(path, "w") as f:
                json.dump(out, f, indent=1, ensure_ascii=False)
                f.write("\n")
            print(f"{table_name:16} {name:22} {result.num_rows} rows")


if __name__ == "__main__":
    main()
