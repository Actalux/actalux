"""The curated re-seed must leave machine-discovered corrections in place.

``seed_corrections.py --apply`` replaces a place's corrections from its JSON file. The
file holds only curated rows, so the delete has to spare the 'auto' rows that
discover_corrections.py writes; deleting by place alone wiped them. The fake client
applies the recorded filters to an in-memory table, so these tests check which rows
survive, not which methods were called.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from scripts.seed_corrections import build_rows, replace_curated

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
CORRECTIONS_FILE = SCRIPTS / "corrections" / "mo_clayton.json"


class _Query:
    def __init__(self, table: _Table) -> None:
        self._table = table
        self._filters: list[tuple[str, str, Any]] = []
        self._op = ""

    def delete(self) -> _Query:
        self._op = "delete"
        return self

    def eq(self, col: str, val: Any) -> _Query:
        self._filters.append(("eq", col, val))
        return self

    def neq(self, col: str, val: Any) -> _Query:
        self._filters.append(("neq", col, val))
        return self

    def _matches(self, row: dict) -> bool:
        for op, col, val in self._filters:
            have = row.get(col)
            if op == "eq" and have != val:
                return False
            # SQL semantics: NULL <> 'auto' is NULL, so a NULL row is not matched.
            if op == "neq" and (have is None or have == val):
                return False
        return True

    def execute(self) -> None:
        assert self._op == "delete"
        self._table.rows = [r for r in self._table.rows if not self._matches(r)]


class _Table:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows

    def delete(self) -> _Query:
        return _Query(self).delete()

    def insert(self, rows: list[dict]) -> _Table:
        self._pending = rows
        return self

    def execute(self) -> None:
        self.rows.extend(self._pending)


class _Client:
    def __init__(self, rows: list[dict]) -> None:
        self.table_ = _Table(rows)

    def table(self, name: str) -> _Table:
        assert name == "name_corrections"
        return self.table_


def _row(place_id: int, mangled: str, provenance: str) -> dict:
    return {"place_id": place_id, "mangled": mangled, "canonical": "X", "provenance": provenance}


def test_reseed_keeps_auto_rows_and_replaces_curated() -> None:
    client = _Client(
        [
            _row(1, "old curated", "asr"),
            _row(1, "found nightly", "auto"),
            _row(2, "other town", "asr"),
        ]
    )
    replace_curated(client, 1, [_row(1, "new curated", "asr")])

    kept = {(r["place_id"], r["mangled"]) for r in client.table_.rows}
    assert kept == {(1, "found nightly"), (1, "new curated"), (2, "other town")}


def test_ryan_hall_is_not_a_curated_correction() -> None:
    # Ryan Hall is a building on the former Fontbonne University campus (6800 Wydown
    # Blvd); correcting it to the city planner's name rewrote the building in a Board
    # of Adjustment transcript.
    data = json.loads(CORRECTIONS_FILE.read_text(encoding="utf-8"))
    mangled = {r["mangled"] for r in build_rows(1, data["corrections"])}
    assert "ryan hall" not in mangled
