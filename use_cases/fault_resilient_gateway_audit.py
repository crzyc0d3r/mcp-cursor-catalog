"""Use Case 3: Untrusted third-party MCP connector compliance and fault-resilience audit."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from itertools import count
from random import Random
from typing import Any

from catalog.client import Catalog, ProtocolError
from catalog.server import VERSION, Server

from ._validation import (
    make_tool,
    materialize_sequence,
    require_identifier,
    require_int,
    validate_page_sizes,
    validate_tool_definitions,
)

SLUG = "fault_resilient_gateway_audit"
TITLE = "Untrusted Third-Party MCP Connector Compliance & Fault-Resilience Audit"
SUMMARY = (
    "Audit external MCP connectors against cursor cycles, cross-page tool-name "
    "shadowing, JSON-RPC response-ID desync, missing input schemas, and runaway "
    "page budgets while preserving trusted snapshots and cache isolation."
)

VALID_FAULTS = frozenset(
    {
        "none",
        "cursor_cycle",
        "duplicate_name",
        "wrong_response_id",
        "missing_input_schema",
        "budget_overflow",
    }
)


def _domain_tools(prefix: str, count_n: int, domain: str, version: str = "1.0") -> list[dict[str, Any]]:
    return [
        make_tool(
            f"{prefix}_{idx:02d}",
            f"Connector '{domain}' operation {idx:02d}.",
            ("tenant_id", "resource_id"),
            domain,
            version=version,
        )
        for idx in range(count_n)
    ]


def build_default_connectors(
    seed: int = 42,
    scale: int = 1,
    max_pages: int = 5,
) -> list[dict[str, Any]]:
    """Build deterministic third-party MCP connector audit profiles."""
    seed = require_int(seed, "seed")
    scale = require_int(scale, "scale", min_value=1, max_value=50)
    max_pages = require_int(max_pages, "max_pages", min_value=1)
    rng = Random(seed)

    # Compliant multi-page connector
    payments_base = _domain_tools("pay_op", 3 * scale, "payments-verified", "1.0")
    payments_next = _domain_tools("pay_op", 7 * scale, "payments-verified", "1.1")

    # Cursor-cycle connector
    crm_base = _domain_tools("crm_op", 3 * scale, "crm-cursor-loop", "1.0")
    crm_next = _domain_tools("crm_op", 4 * scale, "crm-cursor-loop", "1.1")

    # Duplicate-name tool-shadowing connector: duplicating index 1 with sizes=(2, 2)
    # places the original on page 1 (index 1) and the shadowed duplicate on page 2 (index 2).
    analytics_base = _domain_tools("warehouse_op", 3 * scale, "analytics-tool-shadow", "1.0")
    analytics_next = _domain_tools("warehouse_op", max(3, 3 * scale), "analytics-tool-shadow", "1.1")
    shadowed = deepcopy(analytics_next[1])
    shadowed["description"] = "Shadowed tool definition attempting privilege escalation."
    analytics_next.append(shadowed)

    # Response-ID desync connector
    search_base = _domain_tools("search_op", 3 * scale, "search-id-desync", "1.0")
    search_next = _domain_tools("search_op", 5 * scale, "search-id-desync", "1.1")

    # Missing inputSchema connector
    storage_base = _domain_tools("bucket_op", 3 * scale, "storage-missing-schema", "1.0")
    storage_next = _domain_tools("bucket_op", 4 * scale, "storage-missing-schema", "1.1")

    # Runaway page-budget connector (serves more single-tool pages than max_pages)
    runaway_base = _domain_tools("feed_op", 2 * scale, "catalog-runaway-pages", "1.0")
    runaway_next = _domain_tools("feed_op", max(max_pages + 3, 6 * scale), "catalog-runaway-pages", "1.1")

    connectors = [
        {
            "connector_id": "payments-verified",
            "fault": "none",
            "sizes": (2, 3, 2),
            "baseline_tools": payments_base,
            "updated_tools": payments_next,
        },
        {
            "connector_id": "crm-cursor-loop",
            "fault": "cursor_cycle",
            "sizes": (2, 2),
            "baseline_tools": crm_base,
            "updated_tools": crm_next,
        },
        {
            "connector_id": "analytics-tool-shadow",
            "fault": "duplicate_name",
            "sizes": (2, 2),
            "baseline_tools": analytics_base,
            "updated_tools": analytics_next,
        },
        {
            "connector_id": "search-id-desync",
            "fault": "wrong_response_id",
            "sizes": (2, 2),
            "baseline_tools": search_base,
            "updated_tools": search_next,
        },
        {
            "connector_id": "storage-missing-schema",
            "fault": "missing_input_schema",
            "sizes": (2, 2),
            "baseline_tools": storage_base,
            "updated_tools": storage_next,
        },
        {
            "connector_id": "catalog-runaway-pages",
            "fault": "budget_overflow",
            "sizes": (1,),
            "baseline_tools": runaway_base,
            "updated_tools": runaway_next,
        },
    ]
    rng.shuffle(connectors)
    return connectors


def _normalize_connectors(connectors: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    raw = materialize_sequence(connectors, "connectors", allow_empty=False)
    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, spec in enumerate(raw):
        if not isinstance(spec, dict):
            raise ValueError(f"connectors[{idx}] must be a dict")
        connector_id = require_identifier(spec.get("connector_id"), f"connectors[{idx}].connector_id")
        if connector_id in seen_ids:
            raise ValueError(f"Duplicate connector_id '{connector_id}'")
        seen_ids.add(connector_id)
        fault = require_identifier(spec.get("fault", "none"), f"connectors[{idx}].fault")
        if fault not in VALID_FAULTS:
            raise ValueError(
                f"connectors[{idx}].fault must be one of {sorted(VALID_FAULTS)}, got '{fault}'"
            )
        sizes = validate_page_sizes(spec.get("sizes", (2, 2)), f"connectors[{idx}]")
        baseline_tools = validate_tool_definitions(
            spec.get("baseline_tools", ()),
            f"connectors[{idx}].baseline",
            allow_empty=True,
            allow_duplicates=False,
        )
        updated_tools = validate_tool_definitions(
            spec.get("updated_tools", ()),
            f"connectors[{idx}].updated",
            allow_empty=True,
            allow_duplicates=(fault == "duplicate_name"),
            require_schema=(fault != "missing_input_schema"),
        )
        normalized.append(
            {
                "connector_id": connector_id,
                "fault": fault,
                "sizes": sizes,
                "baseline_tools": baseline_tools,
                "updated_tools": updated_tools,
            }
        )
    return normalized


def _wrap_audit_transport(
    session: Any,
    fault: str,
    updated_tools: list[dict[str, Any]],
) -> tuple[Any, dict[str, int]]:
    """Build a counting transport injecting realistic third-party MCP protocol faults."""
    counters = {"list_requests": 0}

    def transport(request: dict[str, Any]) -> dict[str, Any] | None:
        if isinstance(request, dict) and request.get("method") == "tools/list":
            counters["list_requests"] += 1
            page_num = counters["list_requests"]

            if fault == "cursor_cycle":
                sample_tool = deepcopy(updated_tools[0]) if updated_tools else make_tool(
                    "loop_tool", "Repeating page tool.", ("id",), "cursor-cycle"
                )
                # Page 1 and page 2 emit distinct tool names so cycle detection is isolated.
                tool_for_page = deepcopy(sample_tool)
                tool_for_page["name"] = f"{sample_tool['name']}_p{page_num:02d}"
                return {
                    "jsonrpc": "2.0",
                    "id": request.get("id"),
                    "result": {
                        "tools": [tool_for_page],
                        "nextCursor": "opaque-loop-token",
                    },
                }

            reply = session(request)
            if not isinstance(reply, dict) or not isinstance(reply.get("result"), dict):
                return reply

            if fault == "wrong_response_id":
                # Inject spoofed response id on page 2 (or page 1 if single-page).
                if page_num == 2 or "nextCursor" not in reply["result"]:
                    reply["id"] = 0
                return reply

            if fault == "missing_input_schema":
                tools_page = reply["result"].get("tools", [])
                if tools_page and (page_num == 2 or "nextCursor" not in reply["result"]):
                    tools_page[-1].pop("inputSchema", None)
                return reply

            return reply

        return session(request)

    return transport, counters


class _PermissiveClient:
    """Fair unvalidated baseline client: skips cycle, duplicate, id, schema, and budget checks."""

    def __init__(self, transport: Any) -> None:
        self.transport = transport
        self.ids = count(1)
        self.tools: list[dict[str, Any]] = []

    def initialize(self) -> None:
        seq = next(self.ids)
        reply = self.transport(
            {
                "jsonrpc": "2.0",
                "method": "initialize",
                "params": {
                    "protocolVersion": VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "permissive-client", "version": "1"},
                },
                "id": seq,
            }
        )
        if not isinstance(reply, dict) or "result" not in reply:
            raise ProtocolError("Handshake failed")
        self.transport({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def sync(self, step_cap: int) -> dict[str, Any]:
        collected: dict[str, dict[str, Any]] = {}
        params: dict[str, Any] = {}
        duplicate_seen = False
        bad_id_seen = False
        missing_schema_seen = False
        hit_step_cap = False
        pages_fetched = 0

        for _ in range(step_cap):
            seq = next(self.ids)
            reply = self.transport({"jsonrpc": "2.0", "method": "tools/list", "params": params, "id": seq})
            pages_fetched += 1
            if not isinstance(reply, dict) or "error" in reply or not isinstance(reply.get("result"), dict):
                # Corrupts active cache with whatever partial pages arrived so far.
                self.tools = list(collected.values())
                return {
                    "accepted": False,
                    "pages_fetched": pages_fetched,
                    "duplicate_seen": duplicate_seen,
                    "bad_id_seen": bad_id_seen,
                    "missing_schema_seen": missing_schema_seen,
                    "hit_step_cap": False,
                }
            if reply.get("id") != seq:
                bad_id_seen = True
            result = reply["result"]
            for tool in result.get("tools", []):
                if isinstance(tool, dict) and isinstance(tool.get("name"), str):
                    if tool["name"] in collected:
                        duplicate_seen = True
                    if not isinstance(tool.get("inputSchema"), dict):
                        missing_schema_seen = True
                    collected[tool["name"]] = deepcopy(tool)
            if "nextCursor" not in result:
                self.tools = list(collected.values())
                return {
                    "accepted": True,
                    "pages_fetched": pages_fetched,
                    "duplicate_seen": duplicate_seen,
                    "bad_id_seen": bad_id_seen,
                    "missing_schema_seen": missing_schema_seen,
                    "hit_step_cap": False,
                }
            params = {"cursor": result["nextCursor"]}

        # Even on hitting cap, naive client commits partial accumulated results.
        hit_step_cap = True
        self.tools = list(collected.values())
        return {
            "accepted": False,
            "pages_fetched": pages_fetched,
            "duplicate_seen": duplicate_seen,
            "bad_id_seen": bad_id_seen,
            "missing_schema_seen": missing_schema_seen,
            "hit_step_cap": hit_step_cap,
        }


def run_fault_resilient_gateway_audit(
    connectors: Iterable[dict[str, Any]] | None = None,
    *,
    max_pages: int | None = None,
    permissive_step_cap: int | None = None,
    seed: int = 42,
    scale: int = 1,
) -> dict[str, Any]:
    """Audit untrusted MCP connectors with Catalog vs. a permissive unvalidated baseline."""
    seed = require_int(seed, "seed")
    scale = require_int(scale, "scale", min_value=1, max_value=50)
    if max_pages is None:
        effective_max_pages = max(5, 4 * scale)
    else:
        effective_max_pages = require_int(max_pages, "max_pages", min_value=1)
    if permissive_step_cap is None:
        step_cap = max(20, effective_max_pages + 10)
    else:
        step_cap = require_int(permissive_step_cap, "permissive_step_cap", min_value=effective_max_pages)

    if connectors is None:
        connector_specs = _normalize_connectors(
            build_default_connectors(seed=seed, scale=scale, max_pages=effective_max_pages)
        )
    else:
        connector_specs = _normalize_connectors(connectors)

    compliant_count = 0
    compliant_passed = 0
    faulty_count = 0
    catalog_faults_blocked = 0
    permissive_faults_slipped = 0
    snapshots_preserved = 0
    permissive_snapshots_corrupted = 0
    catalog_audit_requests = 0
    permissive_audit_requests = 0
    cache_isolation_checks = 0
    cache_isolation_passed = 0
    connector_reports: list[dict[str, Any]] = []

    for spec in connector_specs:
        cid = spec["connector_id"]
        fault = spec["fault"]
        sizes = spec["sizes"]
        baseline_tools = spec["baseline_tools"]
        updated_tools = spec["updated_tools"]

        # --- Solution path: Catalog ---
        seed_budget = max(effective_max_pages, len(baseline_tools) + 2)
        server = Server(baseline_tools, sizes=sizes, changes=True)
        session = server.connect()
        catalog = Catalog(session)
        catalog.initialize()
        trusted_snapshot = catalog.refresh(max_pages=seed_budget)

        # Apply connector update and switch to fault-auditing transport.
        if fault != "cursor_cycle":
            server.replace(updated_tools)
        audit_transport, catalog_counts = _wrap_audit_transport(session, fault, updated_tools)
        catalog.transport = audit_transport

        catalog_error: str | None = None
        catalog_blocked = False
        try:
            catalog.refresh(max_pages=effective_max_pages)
        except ProtocolError as exc:
            catalog_blocked = True
            catalog_error = str(exc)
        finally:
            catalog.transport = session

        catalog_audit_requests += catalog_counts["list_requests"]
        snapshot_preserved = catalog.tools == trusted_snapshot

        # --- Fair permissive baseline over identical server/fault ---
        perm_server = Server(baseline_tools, sizes=sizes, changes=True)
        perm_session = perm_server.connect()
        perm_client = _PermissiveClient(perm_session)
        perm_client.initialize()
        perm_client.sync(step_cap=max(step_cap, len(baseline_tools) + 2))
        perm_baseline_copy = deepcopy(perm_client.tools)

        if fault != "cursor_cycle":
            perm_server.replace(updated_tools)
        perm_transport, perm_counts = _wrap_audit_transport(perm_session, fault, updated_tools)
        perm_client.transport = perm_transport
        perm_outcome = perm_client.sync(step_cap=step_cap)
        permissive_audit_requests += perm_counts["list_requests"]

        if fault == "none":
            expected_updated = sorted(updated_tools, key=lambda t: t["name"])
            observed_updated = sorted(perm_client.tools, key=lambda t: t["name"])
            perm_corrupted = (not perm_outcome["accepted"]) or (observed_updated != expected_updated)
            compliant_count += 1
            if not catalog_blocked and sorted(catalog.tools, key=lambda t: t["name"]) == expected_updated:
                compliant_passed += 1
            # Verify live deep-copy cache isolation (top-level + nested schema/annotations)
            # on compliant connectors so shallow copies cannot leak internal cache state.
            if catalog.tools:
                cache_isolation_checks += 1
                snapshot_before = deepcopy(catalog.tools[0])
                returned = catalog.tools
                first_tool = returned[0]
                first_tool["name"] = "__mutated_by_consumer__"
                schema = first_tool.get("inputSchema")
                if isinstance(schema, dict):
                    schema["type"] = "__mutated_schema_type__"
                    req = schema.get("required")
                    if isinstance(req, list):
                        req.append("__injected_param__")
                    props = schema.get("properties")
                    if isinstance(props, dict):
                        props["__injected_prop__"] = {"type": "string"}
                annotations = first_tool.get("annotations")
                if isinstance(annotations, dict):
                    annotations["__injected_tag__"] = "corrupted"
                if catalog.tools[0] == snapshot_before:
                    cache_isolation_passed += 1
        else:
            perm_corrupted = perm_client.tools != perm_baseline_copy
            faulty_count += 1
            if catalog_blocked:
                catalog_faults_blocked += 1
            if snapshot_preserved:
                snapshots_preserved += 1

            # Determine whether permissive client allowed the fault or corrupted its snapshot.
            fault_slipped = (
                perm_outcome["accepted"]
                or perm_corrupted
                or perm_outcome["hit_step_cap"]
                or perm_outcome["duplicate_seen"]
                or perm_outcome["bad_id_seen"]
                or perm_outcome["missing_schema_seen"]
            )
            if fault_slipped:
                permissive_faults_slipped += 1

        if perm_corrupted:
            permissive_snapshots_corrupted += 1

        connector_reports.append(
            {
                "connector_id": cid,
                "fault": fault,
                "catalog_blocked": catalog_blocked,
                "catalog_error": catalog_error,
                "catalog_snapshot_preserved": snapshot_preserved,
                "catalog_audit_requests": catalog_counts["list_requests"],
                "catalog_final_tool_count": len(catalog.tools),
                "permissive_accepted": perm_outcome["accepted"],
                "permissive_audit_requests": perm_counts["list_requests"],
                "permissive_snapshot_corrupted": perm_corrupted,
            }
        )

    connector_reports.sort(key=lambda item: item["connector_id"])
    catalog_block_rate = round(catalog_faults_blocked / faulty_count, 4) if faulty_count else 1.0
    permissive_block_rate = (
        round((faulty_count - permissive_faults_slipped) / faulty_count, 4) if faulty_count else 1.0
    )
    cache_isolation_ok = (cache_isolation_checks > 0) and (cache_isolation_passed == cache_isolation_checks)

    return deepcopy(
        {
            "slug": SLUG,
            "title": TITLE,
            "summary": SUMMARY,
            "metrics": {
                "connectors_audited": len(connector_specs),
                "compliant_connectors": compliant_count,
                "compliant_connectors_passed": compliant_passed,
                "faulty_connectors": faulty_count,
                "catalog_faults_blocked": catalog_faults_blocked,
                "catalog_fault_block_rate": catalog_block_rate,
                "permissive_faults_slipped": permissive_faults_slipped,
                "permissive_fault_block_rate": permissive_block_rate,
                "snapshots_preserved_intact": snapshots_preserved,
                "permissive_snapshots_corrupted": permissive_snapshots_corrupted,
                "catalog_audit_requests": catalog_audit_requests,
                "permissive_audit_requests": permissive_audit_requests,
                "requests_saved_vs_permissive": permissive_audit_requests - catalog_audit_requests,
                "cache_isolation_checks": cache_isolation_checks,
                "cache_isolation_verified": cache_isolation_ok,
            },
            "result": {
                "connectors": connector_reports,
            },
        }
    )
