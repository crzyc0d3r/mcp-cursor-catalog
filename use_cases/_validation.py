"""Shared input validation and deterministic tool-schema helpers for use cases."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from typing import Any


def require_int(
    value: Any,
    name: str,
    *,
    min_value: int | None = None,
    max_value: int | None = None,
) -> int:
    """Validate an exact integer (explicitly rejecting bools) within optional bounds."""
    if type(value) is not int:
        raise ValueError(f"'{name}' must be an integer (bool is not allowed), got {type(value).__name__}")
    if min_value is not None and value < min_value:
        raise ValueError(f"'{name}' must be >= {min_value}, got {value}")
    if max_value is not None and value > max_value:
        raise ValueError(f"'{name}' must be <= {max_value}, got {value}")
    return value


def require_bool(value: Any, name: str) -> bool:
    """Validate an exact boolean value."""
    if type(value) is not bool:
        raise ValueError(f"'{name}' must be a bool, got {type(value).__name__}")
    return value


def require_identifier(value: Any, name: str) -> str:
    """Validate a non-empty, non-whitespace-padded string identifier."""
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"'{name}' must be a non-empty string without leading/trailing whitespace")
    return value


def materialize_sequence(
    items: Any,
    name: str,
    *,
    allow_empty: bool = False,
) -> list[Any]:
    """Convert any non-string/non-mapping iterable (including generators) into a list."""
    if items is None or isinstance(items, (str, bytes, bytearray, dict)):
        raise ValueError(f"'{name}' must be a sequence or iterable of items, not {type(items).__name__}")
    if not isinstance(items, Iterable):
        raise ValueError(f"'{name}' must be iterable, got {type(items).__name__}")
    materialized = list(items)
    if not allow_empty and not materialized:
        raise ValueError(f"'{name}' must not be empty")
    return materialized


def validate_page_sizes(sizes: Any, context: str) -> tuple[int, ...]:
    """Validate a non-empty iterable of positive integer page sizes."""
    raw = materialize_sequence(sizes, f"{context}.sizes", allow_empty=False)
    validated = tuple(require_int(n, f"{context}.sizes[{idx}]", min_value=1) for idx, n in enumerate(raw))
    return validated


def validate_tool_definitions(
    tools: Any,
    context: str,
    *,
    allow_empty: bool = True,
    allow_duplicates: bool = False,
    require_schema: bool = True,
) -> list[dict[str, Any]]:
    """Validate and defensively copy an iterable of MCP tool definition dictionaries."""
    raw = materialize_sequence(tools, f"{context}.tools", allow_empty=allow_empty)
    copied: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for idx, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise ValueError(f"{context}.tools[{idx}] must be a dict")
        name = require_identifier(entry.get("name"), f"{context}.tools[{idx}].name")
        if not allow_duplicates and name in seen_names:
            raise ValueError(f"Duplicate tool name '{name}' in {context}.tools")
        seen_names.add(name)
        if require_schema and not isinstance(entry.get("inputSchema"), dict):
            raise ValueError(f"{context}.tools[{idx}].inputSchema must be a dict")
        copied.append(deepcopy(entry))
    return copied


def make_tool(
    name: str,
    description: str,
    required_params: tuple[str, ...],
    domain: str,
    *,
    version: str = "1.0",
) -> dict[str, Any]:
    """Build a realistic MCP tool definition with a structured JSON Schema."""
    require_identifier(name, "name")
    properties = {
        param: {"type": "string", "description": f"Input parameter '{param}' for {name}"}
        for param in required_params
    }
    return {
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "required": list(required_params),
            "additionalProperties": False,
        },
        "annotations": {
            "domain": domain,
            "version": version,
        },
    }
