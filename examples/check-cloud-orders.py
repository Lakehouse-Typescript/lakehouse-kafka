"""Read both committed tables independently after Kafka replay."""

import sys

from deltalake import DeltaTable
from pyiceberg.table import StaticTable


def check(reader, table):
    rows = table.sort_by("id").to_pylist()
    expected = [
        {"id": 9007199254740992, "cents": 125},
        {"id": 9007199254740993, "cents": 345},
    ]
    if rows != expected:
        raise ValueError(f"{reader} returned {rows!r}, expected {expected!r}")
    print(f"{reader} verified both order IDs and prices.")


if __name__ == "__main__":
    metadata, path = sys.argv[1:]
    check("PyIceberg", StaticTable.from_metadata(metadata).scan().to_arrow())
    check("delta-rs", DeltaTable(path).to_pyarrow_table(engine="datafusion"))
