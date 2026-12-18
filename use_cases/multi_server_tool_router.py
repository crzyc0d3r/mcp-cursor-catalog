"""Use Case 1: Multi-server MCP agent tool registry and capability-aware routing."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from random import Random
from typing import Any

from catalog.client import Catalog, ProtocolError
from catalog.server import VERSION, Server

from ._validation import (
    make_tool,
    materialize_sequence,
    require_bool,
    require_identifier,
    require_int,
    validate_page_sizes,
    validate_tool_definitions,
)

SLUG = "multi_server_tool_router"
TITLE = "Multi-Server Agent Tool Registry & Capability-Aware Routing"
SUMMARY = (
    "Discover complete paginated MCP tool catalogs across heterogeneous backend "
    "servers, quarantine incompatible endpoints, enforce listChanged capability "
    "negotiation, and route agent tasks compared with first-page discovery."
)

_INCIDENT_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("incident_create", "Open a severity-classified production incident ticket.", ("service", "severity")),
    ("incident_escalate", "Page the secondary on-call engineer for an active incident.", ("incident_id", "tier")),
    ("pager_ack", "Acknowledge an active on-call alert.", ("alert_id", "responder")),
    ("postmortem_draft", "Generate a structured timeline draft from incident metadata.", ("incident_id",)),
    ("runbook_lookup", "Retrieve verified remediation steps for a service alarm.", ("service", "alarm_code")),
    ("service_rollback", "Revert a service deployment to the previous stable build.", ("service", "revision")),
    ("sla_breach_check", "Compute remaining error budget and SLA risk for an incident.", ("service", "window")),
    ("statuspage_publish", "Post a customer-facing incident update.", ("incident_id", "message")),
    ("triage_assign", "Assign an incident owner based on service ownership rules.", ("incident_id", "team")),
)

_BILLING_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("credit_memo_issue", "Issue an itemized billing credit memo.", ("account_id", "amount_cents")),
    ("dispute_open", "Record a chargeback or invoice dispute workflow.", ("invoice_id", "reason")),
    ("invoice_fetch", "Fetch invoice line items and settlement status.", ("invoice_id",)),
    ("ledger_reconcile", "Compare payment gateway settlements against ledger rows.", ("batch_date",)),
    ("payout_schedule", "Inspect scheduled merchant disbursements.", ("merchant_id",)),
    ("refund_authorize", "Authorize a partial or full payment refund.", ("charge_id", "amount_cents")),
    ("usage_meter_query", "Query metered API usage totals for a billing cycle.", ("account_id", "cycle")),
)

_CODE_REVIEW_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("ci_logs_fetch", "Retrieve failing build step logs for a commit.", ("repo", "commit_sha")),
    ("diff_summarize", "Summarize changed modules and public interfaces in a pull request.", ("repo", "pr_number")),
    ("owners_lookup", "Resolve CODEOWNERS reviewers for modified paths.", ("repo", "path")),
    ("pr_comment_post", "Attach an inline review comment to a pull request.", ("repo", "pr_number", "body")),
    ("release_tag_verify", "Verify signed release tag integrity and changelog entries.", ("repo", "tag")),
    ("security_scan_status", "Fetch static analysis and dependency vulnerability status.", ("repo", "commit_sha")),
)

_LEGACY_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("legacy_cpu_read", "Read legacy host CPU counters.", ("host",)),
    ("legacy_disk_read", "Read legacy disk utilization metrics.", ("host",)),
    ("legacy_mem_read", "Read legacy memory counters.", ("host",)),
)


def _expand_domain_tools(
    base_defs: tuple[tuple[str, str, tuple[str, ...]], ...],
    domain: str,
    scale: int,
) -> list[dict[str, Any]]:
    tools: list[dict[str, Any]] = []
    for shard in range(scale):
        suffix = "" if shard == 0 else f"_s{shard:02d}"
        for name, desc, params in base_defs:
            tools.append(make_tool(f"{name}{suffix}", desc, params, domain))
    return tools


def build_default_fleet(
    seed: int = 42,
    scale: int = 1,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Build deterministic multi-server fleet, agent routing tasks, and live updates."""
    seed = require_int(seed, "seed")
    scale = require_int(scale, "scale", min_value=1, max_value=50)
    rng = Random(seed)

    incident_tools = _expand_domain_tools(_INCIDENT_TOOLS, "incident-ops", scale)
    billing_tools = _expand_domain_tools(_BILLING_TOOLS, "billing-ledger", scale)
    review_tools = _expand_domain_tools(_CODE_REVIEW_TOOLS, "code-review", scale)
    legacy_tools = _expand_domain_tools(_LEGACY_TOOLS, "legacy-metrics", 1)

    servers = [
        {
            "server_id": "incident-ops",
            "tools": incident_tools,
            "sizes": (2, 3, 4),
            "changes": True,
            "protocol_version": VERSION,
            "tools_capability": True,
        },
        {
            "server_id": "billing-ledger",
            "tools": billing_tools,
            "sizes": (2, 1, 2),
            "changes": True,
            "protocol_version": VERSION,
            "tools_capability": True,
        },
        {
            "server_id": "code-review",
            "tools": review_tools,
            "sizes": (2, 2, 2),
            "changes": False,
            "protocol_version": VERSION,
            "tools_capability": True,
        },
        {
            "server_id": "legacy-metrics",
            "tools": legacy_tools,
            "sizes": (2,),
            "changes": False,
            "protocol_version": "2024-11-05",
            "tools_capability": True,
        },
        {
            "server_id": "audit-archive",
            "tools": [],
            "sizes": (2,),
            "changes": False,
            "protocol_version": VERSION,
            "tools_capability": False,
        },
    ]

    # Build realistic multi-step agent tasks covering both first-page and later-page tools.
    task_templates: list[tuple[str, tuple[str, ...]]] = [
        ("triage_outage", ("incident_create", "triage_assign", "statuspage_publish")),
        ("ack_and_lookup", ("incident_create", "incident_escalate")),
        ("rollback_release", ("runbook_lookup", "service_rollback", "sla_breach_check")),
        ("draft_postmortem", ("pager_ack", "postmortem_draft")),
        ("issue_refund", ("invoice_fetch", "refund_authorize")),
        ("reconcile_payout", ("ledger_reconcile", "payout_schedule")),
        ("credit_dispute", ("credit_memo_issue", "dispute_open")),
        ("usage_audit", ("credit_memo_issue", "usage_meter_query")),
        ("review_pr", ("ci_logs_fetch", "diff_summarize")),
        ("verify_release", ("owners_lookup", "release_tag_verify", "security_scan_status")),
        ("cross_domain_refund_incident", ("incident_create", "refund_authorize", "statuspage_publish")),
        ("cross_domain_ci_rollback", ("ci_logs_fetch", "service_rollback", "pr_comment_post")),
    ]

    tasks: list[dict[str, Any]] = []
    for shard in range(scale):
        suffix = "" if shard == 0 else f"_s{shard:02d}"
        for base_id, req_tools in task_templates:
            tasks.append(
                {
                    "task_id": f"{base_id}{suffix}",
                    "required_tools": [f"{tool}{suffix}" for tool in req_tools],
                }
            )
    rng.shuffle(tasks)

    # Post-discovery live update: incident-ops adds a hotfix failover tool (listChanged=True),
    # while code-review receives a server-side update with listChanged=False (unsolicited notify ignored).
    updated_incident_tools = deepcopy(incident_tools) + [
        make_tool(
            "failover_region_switch",
            "Shift active production traffic to the standby region.",
            ("service", "target_region"),
            "incident-ops",
            version="1.1",
        )
    ]
    updated_review_tools = deepcopy(review_tools) + [
        make_tool(
            "branch_protection_audit",
            "Verify required branch protection checks on the default branch.",
            ("repo",),
            "code-review",
            version="1.1",
        )
    ]
    live_updates = [
        {
            "server_id": "incident-ops",
            "tools": updated_incident_tools,
            "send_unsolicited_if_disabled": False,
        },
        {
            "server_id": "code-review",
            "tools": updated_review_tools,
            "send_unsolicited_if_disabled": True,
        },
    ]

    return servers, tasks, live_updates


def _normalize_server_specs(servers: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    raw_servers = materialize_sequence(servers, "servers", allow_empty=False)
    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, spec in enumerate(raw_servers):
        if not isinstance(spec, dict):
            raise ValueError(f"servers[{idx}] must be a dict")
        server_id = require_identifier(spec.get("server_id"), f"servers[{idx}].server_id")
        if server_id in seen_ids:
            raise ValueError(f"Duplicate server_id '{server_id}' in servers")
        seen_ids.add(server_id)
        sizes = validate_page_sizes(spec.get("sizes", (2, 1, 4)), f"servers[{idx}]")
        changes = require_bool(spec.get("changes", True), f"servers[{idx}].changes")
        tools_capability = require_bool(spec.get("tools_capability", True), f"servers[{idx}].tools_capability")
        protocol_version = require_identifier(
            spec.get("protocol_version", VERSION),
            f"servers[{idx}].protocol_version",
        )
        tools = validate_tool_definitions(
            spec.get("tools", ()),
            f"servers[{idx}]",
            allow_empty=True,
            allow_duplicates=False,
        )
        normalized.append(
            {
                "server_id": server_id,
                "tools": tools,
                "sizes": sizes,
                "changes": changes,
                "protocol_version": protocol_version,
                "tools_capability": tools_capability,
            }
        )
    return sorted(normalized, key=lambda item: item["server_id"])


def _normalize_tasks(tasks: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    raw_tasks = materialize_sequence(tasks, "tasks", allow_empty=True)
    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, task in enumerate(raw_tasks):
        if not isinstance(task, dict):
            raise ValueError(f"tasks[{idx}] must be a dict")
        task_id = require_identifier(task.get("task_id"), f"tasks[{idx}].task_id")
        if task_id in seen_ids:
            raise ValueError(f"Duplicate task_id '{task_id}' in tasks")
        seen_ids.add(task_id)
        req_raw = materialize_sequence(task.get("required_tools"), f"tasks[{idx}].required_tools", allow_empty=False)
        req_tools = list(
            dict.fromkeys(
                require_identifier(name, f"tasks[{idx}].required_tools[{j}]")
                for j, name in enumerate(req_raw)
            )
        )
        preferred_server = task.get("preferred_server")
        if preferred_server is not None:
            preferred_server = require_identifier(preferred_server, f"tasks[{idx}].preferred_server")
        normalized.append(
            {
                "task_id": task_id,
                "required_tools": req_tools,
                "preferred_server": preferred_server,
            }
        )
    return normalized


def _normalize_live_updates(
    live_updates: Iterable[dict[str, Any]] | None,
    valid_server_ids: set[str],
) -> list[dict[str, Any]]:
    if live_updates is None:
        return []
    raw_updates = materialize_sequence(live_updates, "live_updates", allow_empty=True)
    normalized: list[dict[str, Any]] = []
    for idx, upd in enumerate(raw_updates):
        if not isinstance(upd, dict):
            raise ValueError(f"live_updates[{idx}] must be a dict")
        server_id = require_identifier(upd.get("server_id"), f"live_updates[{idx}].server_id")
        if server_id not in valid_server_ids:
            raise ValueError(f"live_updates[{idx}] references unknown server_id '{server_id}'")
        tools = validate_tool_definitions(
            upd.get("tools", ()),
            f"live_updates[{idx}]",
            allow_empty=True,
            allow_duplicates=False,
        )
        send_unsolicited = require_bool(
            upd.get("send_unsolicited_if_disabled", False),
            f"live_updates[{idx}].send_unsolicited_if_disabled",
        )
        normalized.append(
            {
                "server_id": server_id,
                "tools": tools,
                "send_unsolicited_if_disabled": send_unsolicited,
            }
        )
    return normalized


def _make_transport(server: Server, protocol_version: str) -> tuple[Any, Any]:
    session = server.connect()
    if protocol_version == VERSION:
        return session, session

    def version_override_transport(request: dict[str, Any]) -> dict[str, Any] | None:
        reply = session(request)
        if (
            isinstance(request, dict)
            and request.get("method") == "initialize"
            and isinstance(reply, dict)
            and isinstance(reply.get("result"), dict)
        ):
            reply["result"]["protocolVersion"] = protocol_version
        return reply

    return session, version_override_transport


def _discover_first_page_baseline(
    server: Server,
    protocol_version: str,
) -> tuple[list[dict[str, Any]], str | None]:
    """Fair single-page baseline: performs MCP handshake, then reads only the first page."""
    _, transport = _make_transport(server, protocol_version)
    client = Catalog(transport)
    try:
        client.initialize()
        page = client.call("tools/list", {})
    except ProtocolError as exc:
        return [], str(exc)
    tools = page.get("tools", [])
    if not isinstance(tools, list):
        return [], "Invalid page"
    return deepcopy(tools), None


def _build_routing_table(
    per_server_tools: dict[str, list[dict[str, Any]]],
) -> tuple[dict[str, str], set[tuple[str, str]], list[dict[str, Any]]]:
    """Build deterministic global tool routing table with lexicographic tie-breaking."""
    owners: dict[str, list[str]] = {}
    qualified: set[tuple[str, str]] = set()
    for server_id in sorted(per_server_tools):
        for tool in per_server_tools[server_id]:
            name = tool["name"]
            owners.setdefault(name, []).append(server_id)
            qualified.add((server_id, name))
    route_by_name = {name: server_ids[0] for name, server_ids in sorted(owners.items())}
    collisions = [
        {"tool_name": name, "servers": server_ids, "selected_server": server_ids[0]}
        for name, server_ids in sorted(owners.items())
        if len(server_ids) > 1
    ]
    return route_by_name, qualified, collisions


def _can_resolve_task(
    task: dict[str, Any],
    route_by_name: dict[str, str],
    qualified: set[tuple[str, str]],
) -> tuple[bool, list[str]]:
    preferred = task["preferred_server"]
    missing: list[str] = []
    for tool_name in task["required_tools"]:
        if preferred is not None:
            if (preferred, tool_name) not in qualified:
                missing.append(tool_name)
        elif tool_name not in route_by_name:
            missing.append(tool_name)
    return len(missing) == 0, missing


def run_multi_server_tool_router(
    servers: Iterable[dict[str, Any]] | None = None,
    tasks: Iterable[dict[str, Any]] | None = None,
    *,
    live_updates: Iterable[dict[str, Any]] | None = None,
    max_pages: int = 1000,
    seed: int = 42,
    scale: int = 1,
) -> dict[str, Any]:
    """Run multi-server paginated MCP tool discovery, quarantine, routing, and live sync."""
    max_pages = require_int(max_pages, "max_pages", min_value=1)
    seed = require_int(seed, "seed")
    scale = require_int(scale, "scale", min_value=1, max_value=50)

    if servers is None:
        default_servers, default_tasks, default_updates = build_default_fleet(seed=seed, scale=scale)
        server_specs = _normalize_server_specs(default_servers)
        task_specs = _normalize_tasks(default_tasks if tasks is None else tasks)
        update_specs = _normalize_live_updates(
            default_updates if live_updates is None else live_updates,
            {s["server_id"] for s in server_specs},
        )
    else:
        server_specs = _normalize_server_specs(servers)
        task_specs = _normalize_tasks([] if tasks is None else tasks)
        update_specs = _normalize_live_updates(live_updates, {s["server_id"] for s in server_specs})

    active_servers: dict[str, Server] = {}
    active_catalogs: dict[str, Catalog] = {}
    full_tools_by_server: dict[str, list[dict[str, Any]]] = {}
    baseline_tools_by_server: dict[str, list[dict[str, Any]]] = {}
    server_reports: list[dict[str, Any]] = []
    quarantined: list[dict[str, str]] = []
    total_pages_fetched = 0
    expected_compatible_tools = 0

    for spec in server_specs:
        server_id = spec["server_id"]
        if spec["tools_capability"] and spec["protocol_version"] == VERSION:
            expected_compatible_tools += len(spec["tools"])
        server = Server(spec["tools"], sizes=spec["sizes"], changes=spec["changes"])
        if not spec["tools_capability"]:
            server.capabilities.clear()

        full_session, full_transport = _make_transport(server, spec["protocol_version"])
        catalog = Catalog(full_transport)

        baseline_tools, baseline_err = _discover_first_page_baseline(server, spec["protocol_version"])
        if baseline_err is None:
            baseline_tools_by_server[server_id] = baseline_tools

        try:
            catalog.initialize()
            discovered = list(catalog.refresh(max_pages=max_pages))
        except ProtocolError as exc:
            total_pages_fetched += len(full_session.page_lengths)
            quarantined.append({"server_id": server_id, "reason": str(exc)})
            server_reports.append(
                {
                    "server_id": server_id,
                    "status": "quarantined",
                    "quarantine_reason": str(exc),
                    "list_changed_negotiated": False,
                    "pages_fetched": len(full_session.page_lengths),
                    "page_lengths": list(full_session.page_lengths),
                    "full_tool_count": 0,
                    "baseline_first_page_count": len(baseline_tools) if baseline_err is None else 0,
                }
            )
            continue

        active_servers[server_id] = server
        active_catalogs[server_id] = catalog
        full_tools_by_server[server_id] = discovered
        total_pages_fetched += len(full_session.page_lengths)
        server_reports.append(
            {
                "server_id": server_id,
                "status": "healthy",
                "quarantine_reason": None,
                "list_changed_negotiated": bool(catalog.changes),
                "pages_fetched": len(full_session.page_lengths),
                "page_lengths": list(full_session.page_lengths),
                "full_tool_count": len(discovered),
                "baseline_first_page_count": len(baseline_tools) if baseline_err is None else 0,
            }
        )

    full_route, full_qualified, collisions = _build_routing_table(full_tools_by_server)
    base_route, base_qualified, _ = _build_routing_table(baseline_tools_by_server)

    full_resolved = 0
    baseline_resolved = 0
    task_outcomes: list[dict[str, Any]] = []
    for task in task_specs:
        full_ok, full_missing = _can_resolve_task(task, full_route, full_qualified)
        base_ok, base_missing = _can_resolve_task(task, base_route, base_qualified)
        if full_ok:
            full_resolved += 1
        if base_ok:
            baseline_resolved += 1
        task_outcomes.append(
            {
                "task_id": task["task_id"],
                "full_resolved": full_ok,
                "baseline_resolved": base_ok,
                "full_missing_tools": full_missing,
                "baseline_missing_tools": base_missing,
            }
        )

    notifications_applied = 0
    notifications_ignored = 0
    notifications_failed = 0
    live_update_events: list[dict[str, Any]] = []
    for upd in update_specs:
        server_id = upd["server_id"]
        if server_id not in active_servers:
            live_update_events.append(
                {
                    "server_id": server_id,
                    "status": "skipped_quarantined",
                    "notification_applied": False,
                    "error": None,
                    "snapshot_preserved": True,
                    "catalog_tool_count_after": 0,
                }
            )
            continue
        server = active_servers[server_id]
        catalog = active_catalogs[server_id]
        prev_snapshot = catalog.tools
        event = server.replace(upd["tools"])
        if event is None and upd["send_unsolicited_if_disabled"]:
            event = {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}

        if event is None:
            live_update_events.append(
                {
                    "server_id": server_id,
                    "status": "no_notification_emitted",
                    "notification_applied": False,
                    "error": None,
                    "snapshot_preserved": catalog.tools == prev_snapshot,
                    "catalog_tool_count_after": len(catalog.tools),
                }
            )
            continue

        refresh_error: str | None = None
        try:
            applied = catalog.notify(event, max_pages=max_pages)
        except ProtocolError as exc:
            applied = False
            refresh_error = str(exc)
            notifications_failed += 1
            live_update_events.append(
                {
                    "server_id": server_id,
                    "status": "refresh_failed",
                    "notification_applied": False,
                    "error": refresh_error,
                    "snapshot_preserved": catalog.tools == prev_snapshot,
                    "catalog_tool_count_after": len(catalog.tools),
                }
            )
            continue

        if applied:
            notifications_applied += 1
        else:
            notifications_ignored += 1
        live_update_events.append(
            {
                "server_id": server_id,
                "status": "refreshed" if applied else "ignored_unnegotiated",
                "notification_applied": applied,
                "error": None,
                "snapshot_preserved": catalog.tools == prev_snapshot,
                "catalog_tool_count_after": len(catalog.tools),
            }
        )

    full_total = sum(len(items) for items in full_tools_by_server.values())
    baseline_total = sum(len(items) for items in baseline_tools_by_server.values())
    post_update_total = sum(len(cat.tools) for cat in active_catalogs.values())
    tasks_evaluated = len(task_specs)
    full_rate = round(full_resolved / tasks_evaluated, 4) if tasks_evaluated else 0.0
    baseline_rate = round(baseline_resolved / tasks_evaluated, 4) if tasks_evaluated else 0.0
    if expected_compatible_tools > 0:
        full_coverage = round(full_total / expected_compatible_tools, 4)
        baseline_coverage = round(baseline_total / expected_compatible_tools, 4)
    elif len(active_catalogs) > 0:
        full_coverage = 1.0
        baseline_coverage = 1.0
    else:
        full_coverage = 0.0
        baseline_coverage = 0.0

    return deepcopy(
        {
            "slug": SLUG,
            "title": TITLE,
            "summary": SUMMARY,
            "metrics": {
                "servers_configured": len(server_specs),
                "healthy_servers": len(active_catalogs),
                "quarantined_servers": len(quarantined),
                "full_tools_discovered": full_total,
                "baseline_first_page_tools": baseline_total,
                "missed_tools_recovered": max(0, full_total - baseline_total),
                "full_discovery_coverage": full_coverage,
                "baseline_discovery_coverage": baseline_coverage,
                "tasks_evaluated": tasks_evaluated,
                "full_tasks_resolved": full_resolved,
                "baseline_tasks_resolved": baseline_resolved,
                "full_task_resolution_rate": full_rate,
                "baseline_task_resolution_rate": baseline_rate,
                "missed_tasks_recovered": max(0, full_resolved - baseline_resolved),
                "total_pages_fetched": total_pages_fetched,
                "cross_server_name_collisions": len(collisions),
                "notifications_applied": notifications_applied,
                "notifications_ignored_unnegotiated": notifications_ignored,
                "notifications_failed": notifications_failed,
                "post_update_tools_total": post_update_total,
            },
            "result": {
                "servers": server_reports,
                "quarantined": quarantined,
                "name_collisions": collisions,
                "task_outcomes": task_outcomes,
                "live_update_events": live_update_events,
            },
        }
    )
