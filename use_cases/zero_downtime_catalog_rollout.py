"""Use Case 2: Zero-downtime rolling MCP tool deployments with mid-page recovery."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from itertools import count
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

SLUG = "zero_downtime_catalog_rollout"
TITLE = "Zero-Downtime Rolling Tool Deployments with Mid-Page Revision Recovery"
SUMMARY = (
    "Preserve complete atomic MCP tool snapshots across concurrent worker sessions "
    "during live server rollouts, recover from expired revision cursors via "
    "list_changed notifications, and verify cross-session token isolation."
)

_V1_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("artifact_verify", "Verify signed container digest before rollout.", ("image_ref",)),
    ("cluster_health", "Check node readiness and pod error budgets.", ("cluster",)),
    ("config_diff", "Diff live runtime config against candidate release manifest.", ("service", "revision")),
    ("deploy_canary", "Deploy release candidate to canary slice.", ("service", "percent")),
    ("rollback_release", "Revert active deployment to last known healthy revision.", ("service",)),
    ("traffic_shift", "Adjust weighted ingress split between revisions.", ("service", "weight")),
)

_V2_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("artifact_verify", "Verify signed container digest and SBOM attestation.", ("image_ref", "sbom_uri")),
    ("autoscale_policy", "Update horizontal autoscaler min/max thresholds.", ("service", "min_replicas")),
    ("cluster_health", "Check node readiness and regional error budgets.", ("cluster", "region")),
    ("config_diff", "Diff live runtime config against candidate release manifest.", ("service", "revision")),
    ("deploy_blue_green", "Provision green deployment pool for cutover.", ("service", "revision")),
    ("drain_node", "Cordon and drain a cluster worker node safely.", ("node_id",)),
    ("quota_audit", "Verify compute quota headroom before scaling.", ("cluster", "namespace")),
    ("rollback_release", "Revert active deployment to last known healthy revision.", ("service",)),
)

_V3_TOOLS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("artifact_verify", "Verify signed container digest and SBOM attestation.", ("image_ref", "sbom_uri")),
    ("autoscale_policy", "Update horizontal autoscaler min/max thresholds.", ("service", "min_replicas")),
    ("cluster_health", "Check node readiness and regional error budgets.", ("cluster", "region")),
    ("deploy_blue_green", "Provision green deployment pool for cutover.", ("service", "revision")),
    ("rollback_release", "Revert active deployment to last known healthy revision.", ("service",)),
    ("slo_gate_check", "Evaluate latency and error SLO gates before promotion.", ("service", "window")),
    ("snapshot_promote", "Promote verified green deployment to primary traffic.", ("service", "revision")),
)


def _expand_stage_tools(
    base_defs: tuple[tuple[str, str, tuple[str, ...]], ...],
    version: str,
    scale: int,
) -> list[dict[str, Any]]:
    tools: list[dict[str, Any]] = []
    for shard in range(scale):
        suffix = "" if shard == 0 else f"_s{shard:02d}"
        for name, desc, params in base_defs:
            tools.append(make_tool(f"{name}{suffix}", desc, params, "deploy-control-plane", version=version))
    return tools


def build_default_rollout(seed: int = 42, scale: int = 1) -> list[dict[str, Any]]:
    """Build a deterministic 3-stage rolling MCP tool deployment schedule."""
    require_int(seed, "seed")
    scale = require_int(scale, "scale", min_value=1, max_value=50)
    return [
        {"version": "v1.0", "tools": _expand_stage_tools(_V1_TOOLS, "1.0", scale)},
        {"version": "v2.0", "tools": _expand_stage_tools(_V2_TOOLS, "2.0", scale)},
        {"version": "v3.0", "tools": _expand_stage_tools(_V3_TOOLS, "3.0", scale)},
    ]


def _normalize_stages(stages: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    raw = materialize_sequence(stages, "stages", allow_empty=False)
    normalized: list[dict[str, Any]] = []
    seen_versions: set[str] = set()
    for idx, stage in enumerate(raw):
        if not isinstance(stage, dict):
            raise ValueError(f"stages[{idx}] must be a dict")
        version = require_identifier(stage.get("version"), f"stages[{idx}].version")
        if version in seen_versions:
            raise ValueError(f"Duplicate rollout stage version '{version}'")
        seen_versions.add(version)
        tools = validate_tool_definitions(
            stage.get("tools", ()),
            f"stages[{idx}]",
            allow_empty=True,
            allow_duplicates=False,
        )
        normalized.append({"version": version, "tools": tools})
    return normalized


class _NaiveStreamingClient:
    """Fair non-atomic baseline: uses real JSON-RPC 2.0 pagination but mutates live cache per page."""

    def __init__(self, transport: Any) -> None:
        self.transport = transport
        self.ids = count(1)
        self.active_tools: list[dict[str, Any]] = []

    def _call(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        seq = next(self.ids)
        reply = self.transport({"jsonrpc": "2.0", "method": method, "params": params, "id": seq})
        if not isinstance(reply, dict) or "error" in reply or not isinstance(reply.get("result"), dict):
            raise ProtocolError(str(reply.get("error") if isinstance(reply, dict) else "Invalid reply"))
        return reply["result"]

    def initialize(self) -> None:
        info = self._call(
            "initialize",
            {
                "protocolVersion": VERSION,
                "capabilities": {},
                "clientInfo": {"name": "naive-streaming", "version": "1"},
            },
        )
        if info.get("protocolVersion") != VERSION:
            raise ProtocolError("Unsupported protocol version")
        self.transport({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def streaming_refresh(self, max_pages: int = 1000) -> bool:
        # Non-atomic update: clears live cache up front and exposes each page immediately.
        self.active_tools = []
        params: dict[str, Any] = {}
        for _ in range(max_pages):
            try:
                result = self._call("tools/list", params)
            except ProtocolError:
                return False
            page_tools = result.get("tools", [])
            if isinstance(page_tools, list):
                self.active_tools.extend(deepcopy(page_tools))
            if "nextCursor" not in result:
                return True
            params = {"cursor": result["nextCursor"]}
        return False


def _canonical_snapshot(tools: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return full tool definitions in Server.replace() canonical name order."""
    return sorted(deepcopy(list(tools)), key=lambda t: t["name"])


def _check_cross_session_isolation(server: Server, workers: list[Catalog]) -> tuple[bool, int]:
    """Verify a cursor minted for one session is rejected (-32602) on another session."""
    donor = workers[0]
    first_page = donor.call("tools/list", {})
    live_token = first_page.get("nextCursor")
    tested_live = isinstance(live_token, str) and bool(live_token)
    probe_token = live_token if tested_live else "foreign-session-cursor-probe"

    if len(workers) > 1:
        targets = workers[1:]
    else:
        probe_client = Catalog(server.connect())
        probe_client.initialize()
        targets = [probe_client]

    rejections = 0
    for target in targets:
        before = target.tools
        try:
            target.call("tools/list", {"cursor": probe_token})
        except ProtocolError as exc:
            if "-32602" in str(exc) and target.tools == before:
                rejections += 1
    return tested_live, rejections


def run_zero_downtime_catalog_rollout(
    stages: Iterable[dict[str, Any]] | None = None,
    *,
    page_sizes: Iterable[int] = (2, 1, 3),
    worker_count: int = 3,
    interrupt_after_page: int = 1,
    max_pages: int = 1000,
    seed: int = 42,
    scale: int = 1,
) -> dict[str, Any]:
    """Simulate concurrent MCP sessions across rolling catalog updates with mid-page interruptions."""
    worker_count = require_int(worker_count, "worker_count", min_value=1, max_value=64)
    interrupt_after_page = require_int(interrupt_after_page, "interrupt_after_page", min_value=1)
    max_pages = require_int(max_pages, "max_pages", min_value=1)
    seed = require_int(seed, "seed")
    scale = require_int(scale, "scale", min_value=1, max_value=50)
    sizes = validate_page_sizes(page_sizes, "rollout")

    stage_specs = _normalize_stages(build_default_rollout(seed=seed, scale=scale) if stages is None else stages)
    stage_snapshots = [_canonical_snapshot(st["tools"]) for st in stage_specs]

    # --- Solution path: Catalog atomic snapshot staging + revision-bound cursors ---
    server = Server(stage_specs[0]["tools"], sizes=sizes, changes=True)
    sessions = [server.connect() for _ in range(worker_count)]
    workers = [Catalog(sess) for sess in sessions]
    for worker in workers:
        worker.initialize()
        worker.refresh(max_pages=max_pages)

    live_cursor_tested, cross_session_rejections = _check_cross_session_isolation(server, workers)

    # --- Fair naive streaming baseline with matched worker_count & rollout schedule ---
    naive_server = Server(stage_specs[0]["tools"], sizes=sizes, changes=True)
    naive_sessions = [naive_server.connect() for _ in range(worker_count)]
    naive_workers = [_NaiveStreamingClient(sess) for sess in naive_sessions]
    for nw in naive_workers:
        nw.initialize()
        nw.streaming_refresh(max_pages=max_pages)

    atomic_checks = 0
    atomic_torn = 0
    naive_checks = 0
    naive_torn = 0
    victim_checks = 0
    atomic_victim_torn = 0
    naive_victim_torn = 0
    mid_page_interruptions = 0
    recovery_notifications = 0
    stage_events: list[dict[str, Any]] = []

    # Verify initial full-definition snapshot integrity across matched worker fleets.
    for worker in workers:
        atomic_checks += 1
        if _canonical_snapshot(worker.tools) != stage_snapshots[0]:
            atomic_torn += 1
    for nw in naive_workers:
        naive_checks += 1
        if _canonical_snapshot(nw.active_tools) != stage_snapshots[0]:
            naive_torn += 1

    for stage_idx in range(1, len(stage_specs)):
        prev_stage = stage_specs[stage_idx - 1]
        next_stage = stage_specs[stage_idx]
        prev_snapshot = stage_snapshots[stage_idx - 1]
        next_snapshot = stage_snapshots[stage_idx]
        victim_idx = (stage_idx - 1 + seed) % worker_count
        victim_session = sessions[victim_idx]
        victim_worker = workers[victim_idx]

        # Atomic path: trigger server.replace() mid-pagination on victim_worker.
        state: dict[str, Any] = {"pages_seen": 0, "triggered": False, "event": None}

        def atomic_interrupt_transport(
            request: dict[str, Any],
            _sess: Any = victim_session,
            _st: dict[str, Any] = state,
            _tools: list[dict[str, Any]] = next_stage["tools"],
        ) -> dict[str, Any] | None:
            reply = _sess(request)
            if (
                isinstance(request, dict)
                and request.get("method") == "tools/list"
                and isinstance(reply, dict)
                and isinstance(reply.get("result"), dict)
                and "nextCursor" in reply["result"]
                and not _st["triggered"]
            ):
                _st["pages_seen"] += 1
                if _st["pages_seen"] >= interrupt_after_page:
                    _st["triggered"] = True
                    _st["event"] = server.replace(_tools)
            return reply

        victim_worker.transport = atomic_interrupt_transport
        expired_cursor_error = False
        try:
            victim_worker.refresh(max_pages=max_pages)
        except ProtocolError as exc:
            if "-32602" in str(exc):
                expired_cursor_error = True
                mid_page_interruptions += 1
            else:
                raise
        finally:
            victim_worker.transport = victim_session

        if not state["triggered"]:
            state["event"] = server.replace(next_stage["tools"])

        # Immediately probe victim's cache after mid-page abort: must still match full prev_snapshot.
        atomic_preserved_prev = False
        if expired_cursor_error:
            atomic_checks += 1
            victim_checks += 1
            atomic_preserved_prev = _canonical_snapshot(victim_worker.tools) == prev_snapshot
            if not atomic_preserved_prev:
                atomic_torn += 1
                atomic_victim_torn += 1

        # Deliver list_changed notification to every worker to recover cleanly to next_stage.
        change_event = state["event"]
        stage_recoveries = 0
        for worker in workers:
            if worker.notify(change_event, max_pages=max_pages):
                stage_recoveries += 1
                recovery_notifications += 1
            atomic_checks += 1
            if _canonical_snapshot(worker.tools) != next_snapshot:
                atomic_torn += 1

        # Fair naive streaming baseline with matched worker_count & identical victim interruption.
        naive_victim_session = naive_sessions[victim_idx]
        naive_victim = naive_workers[victim_idx]
        naive_state: dict[str, Any] = {"pages_seen": 0, "triggered": False}

        def naive_interrupt_transport(
            request: dict[str, Any],
            _sess: Any = naive_victim_session,
            _st: dict[str, Any] = naive_state,
            _tools: list[dict[str, Any]] = next_stage["tools"],
        ) -> dict[str, Any] | None:
            reply = _sess(request)
            if (
                isinstance(request, dict)
                and request.get("method") == "tools/list"
                and isinstance(reply, dict)
                and isinstance(reply.get("result"), dict)
                and "nextCursor" in reply["result"]
                and not _st["triggered"]
            ):
                _st["pages_seen"] += 1
                if _st["pages_seen"] >= interrupt_after_page:
                    _st["triggered"] = True
                    naive_server.replace(_tools)
            return reply

        naive_victim.transport = naive_interrupt_transport
        naive_completed = naive_victim.streaming_refresh(max_pages=max_pages)
        naive_victim.transport = naive_victim_session

        if not naive_state["triggered"]:
            naive_server.replace(next_stage["tools"])
            naive_exposed_count = len(naive_victim.active_tools)
            naive_is_torn = False
        else:
            naive_exposed_count = len(naive_victim.active_tools)
            naive_observed = _canonical_snapshot(naive_victim.active_tools)
            naive_is_torn = (
                (not naive_completed)
                and (naive_observed != prev_snapshot)
                and (naive_observed != next_snapshot)
            )
            naive_checks += 1
            if naive_is_torn:
                naive_torn += 1
                naive_victim_torn += 1

        # Refresh all naive workers after rollout settles so next stage proceeds cleanly.
        for nw in naive_workers:
            nw.streaming_refresh(max_pages=max_pages)
            naive_checks += 1
            if _canonical_snapshot(nw.active_tools) != next_snapshot:
                naive_torn += 1

        stage_events.append(
            {
                "from_version": prev_stage["version"],
                "to_version": next_stage["version"],
                "interrupted_worker": victim_idx,
                "mid_page_interrupted": expired_cursor_error,
                "atomic_preserved_previous_on_abort": atomic_preserved_prev,
                "naive_exposed_tools_on_abort": naive_exposed_count,
                "naive_torn_on_abort": naive_is_torn,
                "workers_recovered": stage_recoveries,
                "target_tool_count": len(next_stage["tools"]),
            }
        )

    final_snapshot = stage_snapshots[-1]
    final_consistent_workers = sum(1 for w in workers if _canonical_snapshot(w.tools) == final_snapshot)
    atomic_integrity_rate = round((atomic_checks - atomic_torn) / atomic_checks, 4) if atomic_checks else 1.0
    naive_integrity_rate = round((naive_checks - naive_torn) / naive_checks, 4) if naive_checks else 1.0
    atomic_victim_integrity = round((victim_checks - atomic_victim_torn) / victim_checks, 4) if victim_checks else 1.0
    naive_victim_integrity = round((victim_checks - naive_victim_torn) / victim_checks, 4) if victim_checks else 1.0

    return deepcopy(
        {
            "slug": SLUG,
            "title": TITLE,
            "summary": SUMMARY,
            "metrics": {
                "rollout_stages": len(stage_specs),
                "worker_sessions": worker_count,
                "mid_page_interruptions": mid_page_interruptions,
                "atomic_snapshots_checked": atomic_checks,
                "atomic_torn_snapshots": atomic_torn,
                "atomic_snapshot_integrity_rate": atomic_integrity_rate,
                "naive_snapshots_checked": naive_checks,
                "naive_torn_snapshots": naive_torn,
                "naive_snapshot_integrity_rate": naive_integrity_rate,
                "interrupted_victim_checks": victim_checks,
                "atomic_victim_torn_snapshots": atomic_victim_torn,
                "naive_victim_torn_snapshots": naive_victim_torn,
                "atomic_victim_integrity_rate": atomic_victim_integrity,
                "naive_victim_integrity_rate": naive_victim_integrity,
                "live_cross_session_token_tested": live_cursor_tested,
                "cross_session_cursor_rejections": cross_session_rejections,
                "recovery_notifications_succeeded": recovery_notifications,
                "final_consistent_workers": final_consistent_workers,
                "final_catalog_tool_count": len(stage_specs[-1]["tools"]),
            },
            "result": {
                "server_final_revision": server.revision,
                "stage_transitions": stage_events,
                "final_tool_names": [tool["name"] for tool in final_snapshot],
            },
        }
    )
