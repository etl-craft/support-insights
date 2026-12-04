"""Read the test inputs independently of the project loader."""

import csv
from pathlib import Path

FILES = Path(__file__).parent / "fixtures/steward"


def fixture_rows(path):
    if path.suffix != ".xlsx":
        with path.open(newline="") as stream:
            return list(csv.DictReader(stream, delimiter="|"))
    from openpyxl import load_workbook

    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        rows = workbook.worksheets[0].values
        header = next(rows)
        return [{key: value for key, value in zip(header, row, strict=True)} for row in rows]
    finally:
        workbook.close()
