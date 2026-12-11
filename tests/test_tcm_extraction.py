from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from conftest import OfflineSafety


pytestmark = pytest.mark.backend


def test_unavailable_extraction_never_uses_native_symbols(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return the existing installation error before touching native types."""
    for name in ("SqlType", "TableDefinition", "TableName", "Connection", "Inserter", "Telemetry"):
        monkeypatch.delattr(offline.app, name, raising=False)
    assert offline.extract([], [("Value", "text", "value")], "unused.hyper") == {
        "success": False,
        "error": "tableauhyperapi not installed. Run: pip install tableauhyperapi",
    }


def test_text_descriptors_materialize_and_insert_with_controlled_native_doubles(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise real helper schema and insertion without native startup or files."""
    calls: list[tuple[Any, ...]] = []
    text_type = object()

    def text() -> object:
        """Record native text materialization."""
        calls.append(("text",))
        return text_type

    class Definition:
        """Capture the native table contract without importing native types."""

        def __init__(self, table_name: tuple[str, str], columns: list[Any]) -> None:
            self.table_name = table_name
            calls.append(("definition", table_name, columns))

        @staticmethod
        def Column(name: str, sql_type: object) -> tuple[str, object]:
            """Retain the materialized type for post-call assertions."""
            return name, sql_type

    @contextmanager
    def process(*args: Any) -> Iterator[SimpleNamespace]:
        """Stand in for the guarded native process only in this test."""
        calls.append(("process", *args))
        yield SimpleNamespace(endpoint="synthetic-endpoint")
        calls.append(("process closed",))

    @contextmanager
    def connection(**kwargs: Any) -> Iterator[SimpleNamespace]:
        """Capture connection options and catalog effects."""
        calls.append(("connection", kwargs))
        catalog = SimpleNamespace(
            create_schema=lambda name: calls.append(("schema", name)),
            create_table=lambda schema: calls.append(("table", schema.table_name)),
        )
        yield SimpleNamespace(catalog=catalog, execute_scalar_query=lambda query: 2)
        calls.append(("connection closed",))

    @contextmanager
    def inserter(connection: Any, schema: Definition) -> Iterator[SimpleNamespace]:
        """Capture actual row values and execution."""
        yield SimpleNamespace(
            add_row=lambda row: calls.append(("row", row)),
            execute=lambda: calls.append(("execute",)),
        )
        calls.append(("inserter closed",))

    for name, value in {
        "HYPER_AVAILABLE": True, "SqlType": SimpleNamespace(text=text),
        "HyperProcess": process, "Connection": connection, "Inserter": inserter,
        "TableDefinition": Definition, "TableName": lambda *parts: parts,
        "Telemetry": SimpleNamespace(DO_NOT_SEND_USAGE_DATA_TO_TABLEAU="no-telemetry"),
        "CreateMode": SimpleNamespace(CREATE_AND_REPLACE="replace"),
    }.items():
        monkeypatch.setattr(offline.app, name, value, raising=False)
    path = str(offline.output / "controlled.hyper")
    result = offline.extract(
        [{"value": "first", "other": "second"}, {"value": "third"}],
        [("Value", "text", "value"), ("Other", "text", "other")], path, "Subscription_Events",
    )
    assert result == {"success": True, "file_path": path, "row_count": 2}
    assert ("process", "no-telemetry", "pulse-api-utilities") in calls
    assert ("connection", {
        "endpoint": "synthetic-endpoint", "create_mode": "replace", "database": path,
    }) in calls
    assert ("schema", "Extract") in calls
    assert ("definition", ("Extract", "Subscription_Events"), [
        ("Value", text_type), ("Other", text_type),
    ]) in calls
    assert ("table", ("Extract", "Subscription_Events")) in calls
    assert [call for call in calls if call[0] == "row"] == [
        ("row", ["first", "second"]), ("row", ["third", None]),
    ]
    assert calls.count(("execute",)) == 1
    for resource in ("inserter", "connection", "process"):
        assert (f"{resource} closed",) in calls
    assert not (offline.output / "controlled.hyper").exists()


@pytest.mark.parametrize("conversion_error", [False, True], ids=["unsupported", "conversion-error"])
def test_descriptor_failure_returns_error_before_native_startup(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch, conversion_error: bool,
) -> None:
    """Keep descriptor errors inside the helper's existing error dictionary."""
    def broken_text() -> None:
        """Simulate native type conversion failing before a process is started."""
        raise ValueError("synthetic conversion failure")

    starts: list[bool] = []

    def unexpected_process(*args: Any) -> None:
        """Record premature startup without crossing the native boundary."""
        starts.append(True)
        raise ValueError("unexpected native startup")

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "SqlType", SimpleNamespace(text=broken_text), raising=False)
    monkeypatch.setattr(offline.app, "HyperProcess", unexpected_process)
    descriptor = "text" if conversion_error else "integer"
    result = offline.extract([], [("Value", descriptor, "value")], "unused.hyper")
    error = "synthetic conversion failure" if conversion_error else "Unsupported Hyper type descriptor: integer"
    assert result["success"] is False
    assert result["error"] == f"Failed to create Hyper extract: {error}"
    assert "ValueError" in result["traceback"]
    assert starts == []
