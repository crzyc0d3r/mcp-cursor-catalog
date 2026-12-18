"""Comprehensive offline tests for practical use cases, core hardening, and benchmarks."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tracemalloc
import unittest
from copy import deepcopy
from pathlib import Path
from unittest import mock

from benchmarks import bench_use_cases
from benchmarks.bench_use_cases import _measure_peak_memory_kb, run_benchmarks
from catalog.client import Catalog, ProtocolError
from catalog.server import VERSION, Server, definitions
from use_cases import (
    USE_CASE_REGISTRY,
    build_default_connectors,
    build_default_fleet,
    build_default_rollout,
    run_all_use_cases,
    run_fault_resilient_gateway_audit,
    run_multi_server_tool_router,
    run_zero_downtime_catalog_rollout,
)
from use_cases._validation import make_tool

REPO_ROOT = Path(__file__).resolve().parent.parent


def _run_cli(args: list[str], *, hashseed: str | None = None) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    for key in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "AZURE_OPENAI_API_KEY",
        "OPENROUTER_API_KEY",
    ):
        env.pop(key, None)
    env["PYTHONUTF8"] = "1"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if hashseed is not None:
        env["PYTHONHASHSEED"] = hashseed
    return subprocess.run(
        [sys.executable, "-B", *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
        check=False,
    )


class CoreHardeningTests(unittest.TestCase):
    """Verify edge-case hardening in catalog.client and catalog.server."""

    def test_initialize_rejects_non_dict_capabilities(self) -> None:
        session = Server([]).connect()

        def null_caps(req: dict) -> dict | None:
            reply = session(req)
            if req.get("method") == "initialize" and isinstance(reply, dict):
                reply["result"]["capabilities"] = None
            return reply

        client = Catalog(null_caps)
        with self.assertRaisesRegex(ProtocolError, "Tool discovery unavailable"):
            client.initialize()

    def test_refresh_rejects_invalid_budget_and_empty_cursor(self) -> None:
        client = Catalog(Server(definitions(3)).connect())
        client.initialize()
        for bad_budget in (0, -2, True, False, "3"):
            with self.assertRaisesRegex(ProtocolError, "budget"):
                client.refresh(max_pages=bad_budget)

        client.transport = lambda req: {
            "jsonrpc": "2.0",
            "id": req["id"],
            "result": {"tools": [], "nextCursor": ""},
        }
        with self.assertRaisesRegex(ProtocolError, "cursor"):
            client.refresh()

    def test_notify_ignores_none_and_non_dict_events(self) -> None:
        client = Catalog(Server(definitions(2), changes=True).connect())
        client.initialize()
        client.refresh()
        self.assertFalse(client.notify(None))
        self.assertFalse(client.notify("not-a-dict"))

    def test_server_and_session_malformed_inputs(self) -> None:
        with self.assertRaises(ValueError):
            definitions(-1)
        with self.assertRaises(ValueError):
            definitions(True)
        with self.assertRaises(ValueError):
            Server([], sizes="21")
        with self.assertRaises(ValueError):
            Server([], sizes=bytearray(b"\x01"))
        with self.assertRaises(ValueError):
            Server([], sizes=None)
        with self.assertRaises(ValueError):
            Server(None)

        # Generator inputs for tools and sizes must work cleanly.
        srv = Server((t for t in definitions(3)), sizes=(n for n in (2, 1)))
        self.assertEqual(srv.sizes, (2, 1))
        self.assertEqual(len(srv.tools), 3)

        session = srv.connect()
        self.assertEqual(session("bad")["error"]["code"], -32600)
        self.assertEqual(session({"jsonrpc": "2.0"})["error"]["code"], -32600)
        self.assertEqual(
            session({"jsonrpc": "2.0", "method": "initialize", "params": None, "id": 1})["error"]["code"],
            -32602,
        )


class MultiServerToolRouterTests(unittest.TestCase):
    """End-to-end, baseline-differentiation, and edge-case tests for UC1."""

    def test_default_fleet_quantitative_invariants(self) -> None:
        out = run_multi_server_tool_router(seed=42)
        self.assertEqual(out["slug"], "multi_server_tool_router")
        m = out["metrics"]

        self.assertEqual(m["servers_configured"], 5)
        self.assertEqual(m["healthy_servers"], 3)
        self.assertEqual(m["quarantined_servers"], 2)
        self.assertEqual(m["full_tools_discovered"], 22)
        self.assertEqual(m["baseline_first_page_tools"], 6)
        self.assertEqual(m["missed_tools_recovered"], 16)
        self.assertEqual(m["total_pages_fetched"], 10)

        self.assertEqual(m["tasks_evaluated"], 12)
        self.assertEqual(m["full_tasks_resolved"], 12)
        self.assertEqual(m["baseline_tasks_resolved"], 3)
        self.assertEqual(m["full_task_resolution_rate"], 1.0)
        self.assertEqual(m["baseline_task_resolution_rate"], 0.25)
        self.assertEqual(m["missed_tasks_recovered"], 9)
        self.assertGreater(m["full_tools_discovered"], m["baseline_first_page_tools"])
        self.assertGreater(m["full_tasks_resolved"], m["baseline_tasks_resolved"])

        self.assertEqual(m["notifications_applied"], 1)
        self.assertEqual(m["notifications_ignored_unnegotiated"], 1)
        self.assertEqual(m["notifications_failed"], 0)
        self.assertEqual(m["post_update_tools_total"], 23)
        self.assertEqual(
            sum(s["baseline_first_page_count"] for s in out["result"]["servers"]),
            m["baseline_first_page_tools"],
        )
        self.assertEqual(
            sum(s["pages_fetched"] for s in out["result"]["servers"]),
            m["total_pages_fetched"],
        )

        quarantined = {q["server_id"]: q["reason"] for q in out["result"]["quarantined"]}
        self.assertIn("legacy-metrics", quarantined)
        self.assertIn("version", quarantined["legacy-metrics"].lower())
        self.assertIn("audit-archive", quarantined)
        self.assertIn("unavailable", quarantined["audit-archive"].lower())

        updates = {u["server_id"]: u for u in out["result"]["live_update_events"]}
        self.assertTrue(updates["incident-ops"]["notification_applied"])
        self.assertEqual(updates["incident-ops"]["status"], "refreshed")
        self.assertEqual(updates["incident-ops"]["catalog_tool_count_after"], 10)
        self.assertFalse(updates["code-review"]["notification_applied"])
        self.assertEqual(updates["code-review"]["status"], "ignored_unnegotiated")
        self.assertEqual(updates["code-review"]["catalog_tool_count_after"], 6)

    def test_live_update_budget_failure_all_quarantined_and_silent_update(self) -> None:
        # Default fleet with max_pages=3: incident-ops succeeds initially (9 tools = 3 pages),
        # then live update grows to 10 tools (4 pages > max_pages=3) -> must handle ProtocolError safely.
        out = run_multi_server_tool_router(max_pages=3, seed=42)
        m = out["metrics"]
        self.assertEqual(m["notifications_failed"], 1)
        self.assertEqual(
            sum(s["pages_fetched"] for s in out["result"]["servers"]),
            m["total_pages_fetched"],
        )
        self.assertEqual(m["total_pages_fetched"], 9)
        updates = {u["server_id"]: u for u in out["result"]["live_update_events"]}
        self.assertEqual(updates["incident-ops"]["status"], "refresh_failed")
        self.assertFalse(updates["incident-ops"]["notification_applied"])
        self.assertTrue(updates["incident-ops"]["snapshot_preserved"])
        self.assertIn("budget", (updates["incident-ops"]["error"] or "").lower())
        self.assertEqual(updates["incident-ops"]["catalog_tool_count_after"], 9)

        # All compatible servers fail refresh under max_pages=1: coverage must drop to 0.0,
        # baseline_first_page_tools and total_pages_fetched must remain consistent with server_reports.
        out_p1 = run_multi_server_tool_router(max_pages=1, seed=42)
        m1 = out_p1["metrics"]
        self.assertEqual(m1["healthy_servers"], 0)
        self.assertEqual(m1["full_discovery_coverage"], 0.0)
        self.assertEqual(
            sum(s["baseline_first_page_count"] for s in out_p1["result"]["servers"]),
            m1["baseline_first_page_tools"],
        )
        self.assertEqual(m1["baseline_first_page_tools"], 6)
        self.assertEqual(
            sum(s["pages_fetched"] for s in out_p1["result"]["servers"]),
            m1["total_pages_fetched"],
        )
        self.assertEqual(m1["total_pages_fetched"], 3)

        # Duplicate required_tools entries deduplicate cleanly in missing-tool outcomes.
        dup_task_out = run_multi_server_tool_router(
            [{"server_id": "s1", "tools": [make_tool("t1", "Tool 1.", ("x",), "d")], "sizes": (1,)}],
            tasks=[{"task_id": "dup_req", "required_tools": ["missing_tool", "missing_tool"]}],
        )
        self.assertEqual(
            dup_task_out["result"]["task_outcomes"][0]["full_missing_tools"],
            ["missing_tool"],
        )

        # Single incompatible server: both coverages must be 0.0 (never hardcoded 1.0).
        out_incompat = run_multi_server_tool_router(
            [{"server_id": "no-tools", "tools": [], "sizes": (2,), "tools_capability": False}]
        )
        self.assertEqual(out_incompat["metrics"]["healthy_servers"], 0)
        self.assertEqual(out_incompat["metrics"]["full_discovery_coverage"], 0.0)
        self.assertEqual(out_incompat["metrics"]["baseline_discovery_coverage"], 0.0)

        # Silent update (changes=False, send_unsolicited_if_disabled=False) reports no_notification_emitted.
        silent = run_multi_server_tool_router(
            [{"server_id": "quiet", "tools": [make_tool("a", "Tool a.", ("x",), "d")], "sizes": (2,), "changes": False}],
            live_updates=[
                {
                    "server_id": "quiet",
                    "tools": [
                        make_tool("a", "Tool a.", ("x",), "d"),
                        make_tool("b", "Tool b.", ("x",), "d"),
                    ],
                    "send_unsolicited_if_disabled": False,
                }
            ],
        )
        self.assertEqual(silent["metrics"]["notifications_ignored_unnegotiated"], 0)
        self.assertEqual(silent["result"]["live_update_events"][0]["status"], "no_notification_emitted")

    def test_empty_catalog_empty_tasks_generators_and_collision_tiebreak(self) -> None:
        shared_a = make_tool("deploy", "Deploy from alpha.", ("env",), "alpha")
        shared_b = make_tool("deploy", "Deploy from beta.", ("env",), "beta")
        servers_list = [
            {"server_id": "srv-b", "tools": [shared_b], "sizes": (1,), "changes": False},
            {"server_id": "srv-a", "tools": [shared_a], "sizes": (1,), "changes": True},
            {"server_id": "srv-empty", "tools": [], "sizes": (2,), "changes": False},
        ]
        tasks_list = [
            {"task_id": "t1", "required_tools": ["deploy"]},
            {"task_id": "t2", "required_tools": ["deploy"], "preferred_server": "srv-b"},
            {"task_id": "t3", "required_tools": ["deploy"], "preferred_server": "srv-empty"},
        ]

        out = run_multi_server_tool_router(
            (s for s in servers_list),
            (t for t in tasks_list),
        )
        m = out["metrics"]
        self.assertEqual(m["healthy_servers"], 3)
        self.assertEqual(m["full_tools_discovered"], 2)
        self.assertEqual(m["cross_server_name_collisions"], 1)
        self.assertEqual(out["result"]["name_collisions"][0]["selected_server"], "srv-a")
        self.assertEqual(m["full_tasks_resolved"], 2)

        # Empty tasks list must not divide by zero.
        out_no_tasks = run_multi_server_tool_router(servers_list, [])
        self.assertEqual(out_no_tasks["metrics"]["tasks_evaluated"], 0)
        self.assertEqual(out_no_tasks["metrics"]["full_task_resolution_rate"], 0.0)

    def test_validation_and_defensive_isolation(self) -> None:
        servers, tasks, updates = build_default_fleet(seed=7)
        servers_snap = deepcopy(servers)
        tasks_snap = deepcopy(tasks)
        updates_snap = deepcopy(updates)

        first = run_multi_server_tool_router(servers, tasks, live_updates=updates, seed=7)
        self.assertEqual(servers, servers_snap)
        self.assertEqual(tasks, tasks_snap)
        self.assertEqual(updates, updates_snap)

        # Mutate returned output and verify subsequent call is unaffected.
        first["metrics"]["full_tools_discovered"] = -999
        first["result"]["servers"].clear()
        second = run_multi_server_tool_router(servers, tasks, live_updates=updates, seed=7)
        self.assertEqual(second["metrics"]["full_tools_discovered"], 22)
        self.assertEqual(len(second["result"]["servers"]), 5)

        with self.assertRaises(ValueError):
            run_multi_server_tool_router([])
        with self.assertRaises(ValueError):
            run_multi_server_tool_router("not-a-list")
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(max_pages=0)
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(max_pages=True)
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(seed=False)
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(scale=0)
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(
                [
                    {"server_id": "dup", "tools": [], "sizes": (1,)},
                    {"server_id": "dup", "tools": [], "sizes": (1,)},
                ]
            )
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(
                [{"server_id": "   ", "tools": [], "sizes": (1,)}]
            )
        with self.assertRaises(ValueError):
            run_multi_server_tool_router(
                [{"server_id": "ok", "tools": [], "sizes": (1,)}],
                live_updates=[{"server_id": "unknown", "tools": []}],
            )


class ZeroDowntimeCatalogRolloutTests(unittest.TestCase):
    """End-to-end, atomic-integrity, and edge-case tests for UC2."""

    def test_default_rollout_atomic_vs_naive_invariants(self) -> None:
        out = run_zero_downtime_catalog_rollout(seed=42)
        self.assertEqual(out["slug"], "zero_downtime_catalog_rollout")
        m = out["metrics"]

        self.assertEqual(m["rollout_stages"], 3)
        self.assertEqual(m["worker_sessions"], 3)
        self.assertEqual(m["mid_page_interruptions"], 2)
        self.assertEqual(m["atomic_torn_snapshots"], 0)
        self.assertEqual(m["atomic_snapshot_integrity_rate"], 1.0)
        self.assertEqual(m["atomic_snapshots_checked"], 11)

        # Fair naive streaming baseline uses matched worker_count (11 checks) and exposes torn snapshots.
        self.assertEqual(m["naive_snapshots_checked"], m["atomic_snapshots_checked"])
        self.assertEqual(m["naive_torn_snapshots"], 2)
        self.assertEqual(m["naive_snapshot_integrity_rate"], round(9 / 11, 4))
        self.assertLess(m["naive_snapshot_integrity_rate"], 1.0)
        self.assertGreater(m["naive_torn_snapshots"], m["atomic_torn_snapshots"])
        self.assertEqual(m["interrupted_victim_checks"], 2)
        self.assertEqual(m["atomic_victim_torn_snapshots"], 0)
        self.assertEqual(m["naive_victim_torn_snapshots"], 2)
        self.assertEqual(m["atomic_victim_integrity_rate"], 1.0)
        self.assertEqual(m["naive_victim_integrity_rate"], 0.0)

        self.assertTrue(m["live_cross_session_token_tested"])
        self.assertEqual(m["cross_session_cursor_rejections"], 2)
        self.assertEqual(m["recovery_notifications_succeeded"], 6)
        self.assertEqual(m["final_consistent_workers"], 3)
        self.assertEqual(m["final_catalog_tool_count"], 7)

        self.assertEqual(out["result"]["server_final_revision"], 3)
        self.assertEqual(
            out["result"]["final_tool_names"],
            [
                "artifact_verify",
                "autoscale_policy",
                "cluster_health",
                "deploy_blue_green",
                "rollback_release",
                "slo_gate_check",
                "snapshot_promote",
            ],
        )
        for tr in out["result"]["stage_transitions"]:
            self.assertTrue(tr["mid_page_interrupted"])
            self.assertTrue(tr["atomic_preserved_previous_on_abort"])
            self.assertTrue(tr["naive_torn_on_abort"])
            self.assertEqual(tr["workers_recovered"], 3)

    def test_shrinking_schema_upgrade_and_non_atomic_stage_reporting(self) -> None:
        # Shrinking schema-upgrade rollout: v1=[a(v1), b(v1), c(v1)] -> v2=[a(v2)].
        # Interrupted naive client retains stale [a(v1)] which shares v2's name but NOT v2's schema.
        stages = [
            {
                "version": "v1.0",
                "tools": [
                    make_tool("a", "v1 tool a", ("old_arg",), "d", version="1.0"),
                    make_tool("b", "v1 tool b", ("x",), "d", version="1.0"),
                    make_tool("c", "v1 tool c", ("x",), "d", version="1.0"),
                ],
            },
            {
                "version": "v2.0",
                "tools": [
                    make_tool("a", "v2 tool a", ("new_arg",), "d", version="2.0"),
                ],
            },
        ]
        out = run_zero_downtime_catalog_rollout(stages, page_sizes=(1, 2), worker_count=2, seed=42)
        self.assertEqual(out["metrics"]["mid_page_interruptions"], 1)
        self.assertEqual(out["metrics"]["atomic_torn_snapshots"], 0)
        self.assertEqual(out["metrics"]["naive_torn_snapshots"], 1)
        self.assertTrue(out["result"]["stage_transitions"][0]["naive_torn_on_abort"])
        self.assertTrue(out["result"]["stage_transitions"][0]["atomic_preserved_previous_on_abort"])

        # Verify atomic_preserved_previous_on_abort reflects actual cache preservation under fault.
        orig_refresh = Catalog.refresh

        def broken_non_atomic_refresh(self_cat: Catalog, max_pages: int = 1000):
            if not self_cat.ready:
                raise ProtocolError("Initialize first")
            found, tokens, params = {}, set(), {}
            for _ in range(max_pages):
                result = self_cat.call("tools/list", params)
                for tool in result["tools"]:
                    found[tool["name"]] = deepcopy(tool)
                # Buggy early partial commit before checking next pages:
                self_cat._cache = tuple(found.values())
                if "nextCursor" not in result:
                    return self_cat.tools
                cursor = result["nextCursor"]
                tokens.add(cursor)
                params = {"cursor": cursor}
            raise ProtocolError("Page budget exceeded")

        with mock.patch.object(Catalog, "refresh", broken_non_atomic_refresh):
            faulted = run_zero_downtime_catalog_rollout(seed=42)
        self.assertEqual(faulted["metrics"]["atomic_torn_snapshots"], 2)
        self.assertEqual(faulted["metrics"]["atomic_victim_torn_snapshots"], 2)
        for tr in faulted["result"]["stage_transitions"]:
            self.assertFalse(tr["atomic_preserved_previous_on_abort"])
        self.assertIs(Catalog.refresh, orig_refresh)

    def test_single_stage_empty_tools_and_generators(self) -> None:
        stages = [{"version": "v1", "tools": []}]
        out = run_zero_downtime_catalog_rollout(
            (s for s in stages),
            page_sizes=(n for n in (2, 1)),
            worker_count=1,
            seed=3,
        )
        m = out["metrics"]
        self.assertEqual(m["rollout_stages"], 1)
        self.assertEqual(m["mid_page_interruptions"], 0)
        self.assertEqual(m["atomic_torn_snapshots"], 0)
        self.assertEqual(m["naive_torn_snapshots"], 0)
        self.assertEqual(m["cross_session_cursor_rejections"], 1)
        self.assertEqual(m["final_consistent_workers"], 1)
        self.assertEqual(m["final_catalog_tool_count"], 0)

    def test_validation_and_defensive_isolation(self) -> None:
        stages = build_default_rollout(seed=11)
        stages_snap = deepcopy(stages)
        first = run_zero_downtime_catalog_rollout(stages, seed=11)
        self.assertEqual(stages, stages_snap)

        first["result"]["final_tool_names"].append("mutated")
        second = run_zero_downtime_catalog_rollout(stages, seed=11)
        self.assertNotIn("mutated", second["result"]["final_tool_names"])

        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout([])
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(
                [{"version": "v1", "tools": []}, {"version": "v1", "tools": []}]
            )
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(worker_count=0)
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(worker_count=True)
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(interrupt_after_page=0)
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(page_sizes=(0,))
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(max_pages=False)
        with self.assertRaises(ValueError):
            run_zero_downtime_catalog_rollout(seed=True)


class FaultResilientGatewayAuditTests(unittest.TestCase):
    """End-to-end, fault-blocking, cache-isolation, and edge-case tests for UC3."""

    def test_default_connectors_block_all_faults_and_beat_permissive(self) -> None:
        out = run_fault_resilient_gateway_audit(seed=42)
        self.assertEqual(out["slug"], "fault_resilient_gateway_audit")
        m = out["metrics"]

        self.assertEqual(m["connectors_audited"], 6)
        self.assertEqual(m["compliant_connectors"], 1)
        self.assertEqual(m["compliant_connectors_passed"], 1)
        self.assertEqual(m["faulty_connectors"], 5)
        self.assertEqual(m["catalog_faults_blocked"], 5)
        self.assertEqual(m["catalog_fault_block_rate"], 1.0)
        self.assertEqual(m["snapshots_preserved_intact"], 5)

        self.assertEqual(m["permissive_faults_slipped"], 5)
        self.assertEqual(m["permissive_fault_block_rate"], 0.0)
        self.assertEqual(m["permissive_snapshots_corrupted"], 5)
        self.assertGreater(m["requests_saved_vs_permissive"], 0)
        self.assertLess(m["catalog_audit_requests"], m["permissive_audit_requests"])

        self.assertEqual(m["cache_isolation_checks"], 1)
        self.assertTrue(m["cache_isolation_verified"])

        by_id = {c["connector_id"]: c for c in out["result"]["connectors"]}
        # Compliant connector succeeds, updates to 7 tools, and is NOT marked corrupted.
        self.assertFalse(by_id["payments-verified"]["catalog_blocked"])
        self.assertEqual(by_id["payments-verified"]["catalog_final_tool_count"], 7)
        self.assertFalse(by_id["payments-verified"]["permissive_snapshot_corrupted"])
        self.assertEqual(
            sum(1 for c in out["result"]["connectors"] if c["permissive_snapshot_corrupted"]),
            m["permissive_snapshots_corrupted"],
        )

        # Every fault class must be blocked with the specific ProtocolError and preserve baseline.
        expected_error_tokens = {
            "crm-cursor-loop": "repeated",
            "analytics-tool-shadow": "duplicate",
            "search-id-desync": "id",
            "storage-missing-schema": "schema",
            "catalog-runaway-pages": "budget",
        }
        for cid, token in expected_error_tokens.items():
            rec = by_id[cid]
            self.assertTrue(rec["catalog_blocked"], f"{cid} was not blocked")
            self.assertTrue(rec["catalog_snapshot_preserved"], f"{cid} baseline snapshot was corrupted")
            self.assertIn(token, (rec["catalog_error"] or "").lower(), f"{cid} unexpected error: {rec['catalog_error']}")
            self.assertTrue(rec["permissive_snapshot_corrupted"], f"{cid} permissive baseline did not diverge")

        # Cycle detection must use far fewer requests than permissive client.
        self.assertLess(
            by_id["crm-cursor-loop"]["catalog_audit_requests"],
            by_id["crm-cursor-loop"]["permissive_audit_requests"],
        )

    def test_boundary_max_pages_one_and_generator_inputs(self) -> None:
        connectors = [
            {
                "connector_id": "single-ok",
                "fault": "none",
                "sizes": (2,),
                "baseline_tools": [make_tool("a", "Tool a.", ("x",), "ok")],
                "updated_tools": [
                    make_tool("a", "Tool a.", ("x",), "ok"),
                    make_tool("b", "Tool b.", ("y",), "ok"),
                ],
            }
        ]
        out = run_fault_resilient_gateway_audit((c for c in connectors), max_pages=1, permissive_step_cap=1)
        m = out["metrics"]
        self.assertEqual(m["connectors_audited"], 1)
        self.assertEqual(m["compliant_connectors_passed"], 1)
        self.assertEqual(m["faulty_connectors"], 0)
        self.assertTrue(m["cache_isolation_verified"])
        self.assertFalse(out["result"]["connectors"][0]["permissive_snapshot_corrupted"])

        # Empty compliant catalog runs 0 isolation checks and must not report vacuous verification.
        empty_out = run_fault_resilient_gateway_audit(
            [
                {
                    "connector_id": "ok-empty",
                    "fault": "none",
                    "sizes": (2,),
                    "baseline_tools": [],
                    "updated_tools": [],
                }
            ]
        )
        self.assertEqual(empty_out["metrics"]["cache_isolation_checks"], 0)
        self.assertFalse(empty_out["metrics"]["cache_isolation_verified"])

        # Tight cap causing compliant connector truncation must stay consistent between per-item and aggregate.
        tight_default = run_fault_resilient_gateway_audit(max_pages=1, permissive_step_cap=1, seed=42)
        self.assertEqual(
            sum(1 for c in tight_default["result"]["connectors"] if c["permissive_snapshot_corrupted"]),
            tight_default["metrics"]["permissive_snapshots_corrupted"],
        )
        self.assertEqual(tight_default["metrics"]["permissive_snapshots_corrupted"], 6)

        tight_custom = run_fault_resilient_gateway_audit(
            [
                {
                    "connector_id": "compliant-3p",
                    "fault": "none",
                    "sizes": (1,),
                    "baseline_tools": [make_tool("t0", "Tool 0.", ("x",), "ok")],
                    "updated_tools": [
                        make_tool("t0", "Tool 0.", ("x",), "ok"),
                        make_tool("t1", "Tool 1.", ("x",), "ok"),
                        make_tool("t2", "Tool 2.", ("x",), "ok"),
                    ],
                }
            ],
            max_pages=1,
            permissive_step_cap=2,
        )
        self.assertTrue(tight_custom["result"]["connectors"][0]["permissive_snapshot_corrupted"])
        self.assertEqual(tight_custom["metrics"]["permissive_snapshots_corrupted"], 1)

    def test_validation_and_defensive_isolation(self) -> None:
        connectors = build_default_connectors(seed=9)
        snap = deepcopy(connectors)
        first = run_fault_resilient_gateway_audit(connectors, seed=9)
        self.assertEqual(connectors, snap)

        first["result"]["connectors"].clear()
        second = run_fault_resilient_gateway_audit(connectors, seed=9)
        self.assertEqual(len(second["result"]["connectors"]), 6)

        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit([])
        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit(
                [{"connector_id": "c1", "fault": "unknown_fault", "baseline_tools": [], "updated_tools": []}]
            )
        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit(
                [
                    {"connector_id": "dup", "fault": "none", "baseline_tools": [], "updated_tools": []},
                    {"connector_id": "dup", "fault": "none", "baseline_tools": [], "updated_tools": []},
                ]
            )
        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit(max_pages=0)
        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit(max_pages=True)
        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit(max_pages=10, permissive_step_cap=5)
        with self.assertRaises(ValueError):
            run_fault_resilient_gateway_audit(seed=False)

    def test_cache_isolation_detects_no_copy_and_shallow_copy_mutants(self) -> None:
        # Direct deep-copy isolation check on Catalog.tools for nested schema & annotations
        tool = make_tool("pay_op_00", "Process payment.", ("tenant_id", "resource_id"), "payments")
        client = Catalog(Server([tool], sizes=(2,)).connect())
        client.initialize()
        client.refresh()
        snapshot = deepcopy(client.tools[0])
        leaked = client.tools
        leaked[0]["name"] = "__mutated__"
        leaked[0]["inputSchema"]["type"] = "__mutated_type__"
        leaked[0]["inputSchema"]["required"].append("__injected__")
        leaked[0]["inputSchema"]["properties"]["__extra__"] = {"type": "string"}
        leaked[0]["annotations"]["__injected__"] = "corrupted"
        self.assertEqual(client.tools[0], snapshot)

        # Mutant A: Catalog.tools returns raw internal tuple without copying -> MUST fail isolation check
        with mock.patch.object(Catalog, "tools", new=property(lambda s: s._cache)):
            out_nocopy = run_fault_resilient_gateway_audit(seed=42)
        self.assertEqual(out_nocopy["metrics"]["cache_isolation_checks"], 1)
        self.assertFalse(out_nocopy["metrics"]["cache_isolation_verified"])

        # Mutant B: Catalog.tools returns 1-level shallow copy -> nested schema/annotations leak -> MUST fail
        with mock.patch.object(
            Catalog,
            "tools",
            new=property(lambda s: tuple(dict(t) for t in s._cache)),
        ):
            out_shallow = run_fault_resilient_gateway_audit(seed=42)
        self.assertEqual(out_shallow["metrics"]["cache_isolation_checks"], 1)
        self.assertFalse(out_shallow["metrics"]["cache_isolation_verified"])


class DeterminismCliAndBenchmarkTests(unittest.TestCase):
    """Verify PYTHONHASHSEED determinism, CLI contracts, and benchmark rigor."""

    def test_use_cases_cli_determinism_across_hashseeds_and_cp437(self) -> None:
        p1 = _run_cli(["-m", "use_cases", "--json", "--seed", "42"], hashseed="1")
        p2 = _run_cli(["-m", "use_cases", "--json", "--seed", "42"], hashseed="42")
        self.assertEqual(p1.returncode, 0, p1.stderr)
        self.assertEqual(p2.returncode, 0, p2.stderr)
        self.assertEqual(p1.stdout, p2.stdout)

        parsed = json.loads(p1.stdout)
        slugs = [entry["slug"] for entry in parsed["use_cases"]]
        self.assertEqual(slugs, [entry["slug"] for entry in USE_CASE_REGISTRY])
        self.assertEqual(len(slugs), 3)

        # Single-use-case CLI filter works and rejects unknown slug via run_all_use_cases.
        single = _run_cli(["-m", "use_cases", "--json", "--use-case", "multi_server_tool_router"])
        self.assertEqual(single.returncode, 0, single.stderr)
        single_data = json.loads(single.stdout)
        self.assertEqual([e["slug"] for e in single_data["use_cases"]], ["multi_server_tool_router"])
        with self.assertRaises(ValueError):
            run_all_use_cases(only="nonexistent")

        # Human-readable text mode must be cp437-encodable (Windows console safe).
        text_proc = _run_cli(["-m", "use_cases"])
        self.assertEqual(text_proc.returncode, 0, text_proc.stderr)
        text_proc.stdout.encode("cp437")
        self.assertIn("multi_server_tool_router", text_proc.stdout)

    def test_benchmarks_schema_timings_determinism_and_cli(self) -> None:
        report = run_benchmarks(runs=5, seed=42, warmup=1)
        self.assertEqual(report["protocol_version"], VERSION)
        self.assertEqual(report["runs"], 5)
        self.assertEqual(report["seed"], 42)
        entries = report["benchmarks"]
        self.assertEqual(len(entries), 3)

        expected_slugs = {item["slug"] for item in USE_CASE_REGISTRY}
        self.assertEqual({e["slug"] for e in entries}, expected_slugs)

        direct_metrics = {
            item["slug"]: item["metrics"] for item in run_all_use_cases(seed=42)["use_cases"]
        }
        for entry in entries:
            self.assertEqual(entry["runs"], 5)
            self.assertGreater(entry["mean_ms"], 0.0)
            self.assertGreater(entry["p50_ms"], 0.0)
            self.assertGreaterEqual(entry["p95_ms"], entry["p50_ms"])
            self.assertGreater(entry["ops_per_sec"], 0.0)
            self.assertGreater(entry["peak_memory_kb"], 0.0)
            self.assertGreater(entry["baseline_comparison"]["catalog_mean_ms"], 0.0)
            self.assertGreater(entry["baseline_comparison"]["baseline_mean_ms"], 0.0)
            self.assertGreater(entry["scaling"]["scale_4x_mean_ms"], 0.0)
            self.assertEqual(entry["quality_metrics"], direct_metrics[entry["slug"]])

        by_slug = {e["slug"]: e for e in entries}
        self.assertEqual(by_slug["multi_server_tool_router"]["baseline_comparison"]["catalog_observed_count"], 22)
        self.assertEqual(by_slug["multi_server_tool_router"]["baseline_comparison"]["baseline_observed_count"], 6)
        self.assertEqual(by_slug["zero_downtime_catalog_rollout"]["baseline_comparison"]["worker_count"], 3)
        self.assertEqual(by_slug["zero_downtime_catalog_rollout"]["baseline_comparison"]["catalog_observed_count"], 21)
        self.assertEqual(by_slug["zero_downtime_catalog_rollout"]["baseline_comparison"]["baseline_observed_count"], 21)
        self.assertEqual(by_slug["fault_resilient_gateway_audit"]["baseline_comparison"]["catalog_observed_count"], 5)
        self.assertEqual(by_slug["fault_resilient_gateway_audit"]["baseline_comparison"]["baseline_observed_count"], 6)

        # Mutating an isolated comparison helper to dummy arithmetic MUST fail run_benchmarks verification
        with mock.patch.object(bench_use_cases, "_router_catalog_only", side_effect=lambda _: sum(range(200))):
            with self.assertRaisesRegex(RuntimeError, "Isolated router benchmark helper mismatch"):
                run_benchmarks(runs=1, seed=42, warmup=0)

        # CLI --json determinism for quality_metrics across PYTHONHASHSEED values.
        b1 = _run_cli(
            ["-m", "benchmarks.bench_use_cases", "--json", "--runs", "4", "--seed", "7", "--warmup", "1"],
            hashseed="1",
        )
        b2 = _run_cli(
            ["-m", "benchmarks.bench_use_cases", "--json", "--runs", "4", "--seed", "7", "--warmup", "1"],
            hashseed="42",
        )
        self.assertEqual(b1.returncode, 0, b1.stderr)
        self.assertEqual(b2.returncode, 0, b2.stderr)
        d1, d2 = json.loads(b1.stdout), json.loads(b2.stdout)
        self.assertEqual(
            [e["quality_metrics"] for e in d1["benchmarks"]],
            [e["quality_metrics"] for e in d2["benchmarks"]],
        )

        # Table mode must be cp437-safe, and invalid CLI flags (lower + upper bounds) exit cleanly via argparse.
        tbl = _run_cli(["-m", "benchmarks.bench_use_cases", "--runs", "2", "--warmup", "0"])
        self.assertEqual(tbl.returncode, 0, tbl.stderr)
        tbl.stdout.encode("cp437")

        one_run = _run_cli(["-m", "benchmarks.bench_use_cases", "--json", "--runs", "1", "--warmup", "0"])
        self.assertEqual(one_run.returncode, 0, one_run.stderr)
        one_data = json.loads(one_run.stdout)
        self.assertEqual(one_data["scale_runs"], 1)
        self.assertEqual(one_data["compare_runs"], 1)

        for bad_flags in (
            ["--runs", "0"],
            ["--runs", "5001"],
            ["--warmup", "-1"],
            ["--warmup", "101"],
        ):
            bad = _run_cli(["-m", "benchmarks.bench_use_cases", *bad_flags])
            self.assertEqual(bad.returncode, 2, f"Expected argparse exit 2 for {bad_flags}: {bad.stderr}")
            self.assertNotIn("Traceback", bad.stderr)

        # Pre-active tracemalloc must subtract pre-existing live heap bytes.
        tracemalloc.start()
        try:
            preexisting = bytearray(512 * 1024)
            delta_kb = _measure_peak_memory_kb(lambda: [0] * 1000)
            self.assertLess(delta_kb, 100.0)
            del preexisting
        finally:
            tracemalloc.stop()

        for kwargs in ({"runs": 0}, {"runs": True}, {"warmup": -1}, {"seed": False}):
            with self.assertRaises(ValueError):
                run_benchmarks(**kwargs)


if __name__ == "__main__":
    unittest.main()
