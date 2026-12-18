"""Practical offline use cases for MCP 2025-11-25 paginated tool discovery."""

from __future__ import annotations

from typing import Any

from .fault_resilient_gateway_audit import (
    SLUG as AUDIT_SLUG,
    SUMMARY as AUDIT_SUMMARY,
    TITLE as AUDIT_TITLE,
    build_default_connectors,
    run_fault_resilient_gateway_audit,
)
from .multi_server_tool_router import (
    SLUG as ROUTER_SLUG,
    SUMMARY as ROUTER_SUMMARY,
    TITLE as ROUTER_TITLE,
    build_default_fleet,
    run_multi_server_tool_router,
)
from .zero_downtime_catalog_rollout import (
    SLUG as ROLLOUT_SLUG,
    SUMMARY as ROLLOUT_SUMMARY,
    TITLE as ROLLOUT_TITLE,
    build_default_rollout,
    run_zero_downtime_catalog_rollout,
)
from ._validation import require_int

USE_CASE_REGISTRY: tuple[dict[str, Any], ...] = (
    {
        "slug": ROUTER_SLUG,
        "title": ROUTER_TITLE,
        "summary": ROUTER_SUMMARY,
        "module": "use_cases/multi_server_tool_router.py",
        "runner": run_multi_server_tool_router,
    },
    {
        "slug": ROLLOUT_SLUG,
        "title": ROLLOUT_TITLE,
        "summary": ROLLOUT_SUMMARY,
        "module": "use_cases/zero_downtime_catalog_rollout.py",
        "runner": run_zero_downtime_catalog_rollout,
    },
    {
        "slug": AUDIT_SLUG,
        "title": AUDIT_TITLE,
        "summary": AUDIT_SUMMARY,
        "module": "use_cases/fault_resilient_gateway_audit.py",
        "runner": run_fault_resilient_gateway_audit,
    },
)


def run_all_use_cases(seed: int = 42, only: str | None = None) -> dict[str, Any]:
    """Execute all (or one selected) practical use cases deterministically."""
    seed = require_int(seed, "seed")
    selected = USE_CASE_REGISTRY
    if only is not None:
        selected = tuple(item for item in USE_CASE_REGISTRY if item["slug"] == only)
        if not selected:
            valid = ", ".join(item["slug"] for item in USE_CASE_REGISTRY)
            raise ValueError(f"Unknown use case '{only}'. Valid slugs: {valid}")
    results = [entry["runner"](seed=seed) for entry in selected]
    return {"use_cases": results}


__all__ = [
    "USE_CASE_REGISTRY",
    "build_default_connectors",
    "build_default_fleet",
    "build_default_rollout",
    "run_all_use_cases",
    "run_fault_resilient_gateway_audit",
    "run_multi_server_tool_router",
    "run_zero_downtime_catalog_rollout",
]
