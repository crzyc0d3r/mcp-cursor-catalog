"""Offline benchmark suite for MCP cursor catalog practical use cases.

Measures real wall-clock latency (time.perf_counter), isolated peak memory
(tracemalloc outside the timing loop), 1x vs 4x workload scaling, and
deterministic quality metrics without network calls or synthetic sleeps.
"""

from __future__ import annotations

import argparse
import gc
import json
import math
import sys
import time
import tracemalloc
from collections.abc import Callable, Sequence
from typing import Any

from catalog.client import Catalog, ProtocolError
from catalog.server import VERSION, Server
from use_cases._validation import require_int
from use_cases.fault_resilient_gateway_audit import (
    SLUG as AUDIT_SLUG,
    _PermissiveClient,
    _wrap_audit_transport,
    build_default_connectors,
    run_fault_resilient_gateway_audit,
)
from use_cases.multi_server_tool_router import (
    SLUG as ROUTER_SLUG,
    _discover_first_page_baseline,
    _make_transport,
    build_default_fleet,
    run_multi_server_tool_router,
)
from use_cases.zero_downtime_catalog_rollout import (
    SLUG as ROLLOUT_SLUG,
    _NaiveStreamingClient,
    build_default_rollout,
    run_zero_downtime_catalog_rollout,
)


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("Cannot compute percentile of empty samples")
    if len(sorted_values) == 1:
        return sorted_values[0]
    pos = (len(sorted_values) - 1) * (pct / 100.0)
    lo = int(pos)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = pos - lo
    return sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo])


def _time_callable(fn: Callable[[], Any], runs: int, warmup: int) -> tuple[dict[str, float], Any]:
    last_result: Any = None
    for _ in range(warmup):
        last_result = fn()
    samples_ms: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        last_result = fn()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        samples_ms.append(elapsed_ms)
    samples_ms.sort()
    mean_ms = sum(samples_ms) / len(samples_ms)
    p50_ms = _percentile(samples_ms, 50.0)
    p95_ms = _percentile(samples_ms, 95.0)
    if not (math.isfinite(mean_ms) and mean_ms > 0 and p50_ms > 0 and p95_ms >= p50_ms):
        raise RuntimeError(
            f"Invalid benchmark timings observed: mean={mean_ms}, p50={p50_ms}, p95={p95_ms}"
        )
    ops_per_sec = 1000.0 / mean_ms
    timing = {
        "mean_ms": round(mean_ms, 4),
        "p50_ms": round(p50_ms, 4),
        "p95_ms": round(p95_ms, 4),
        "ops_per_sec": round(ops_per_sec, 2),
    }
    return timing, last_result


def _measure_peak_memory_kb(fn: Callable[[], Any]) -> float:
    """Measure peak Python heap allocation in a dedicated pass isolated from latency timing."""
    gc.collect()
    was_tracing = tracemalloc.is_tracing()
    if was_tracing:
        baseline_current, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
        fn()
        _, peak_bytes = tracemalloc.get_traced_memory()
        delta_bytes = max(0, peak_bytes - baseline_current)
    else:
        tracemalloc.start()
        try:
            tracemalloc.reset_peak()
            fn()
            _, peak_bytes = tracemalloc.get_traced_memory()
            delta_bytes = peak_bytes
        finally:
            tracemalloc.stop()
    return round(delta_bytes / 1024.0, 2)


def _prepare_router_servers(servers: list[dict[str, Any]]) -> list[tuple[Server, str]]:
    """Pre-build read-only Server instances outside timed UC1 protocol discovery loops."""
    prepared: list[tuple[Server, str]] = []
    for spec in servers:
        server = Server(spec["tools"], sizes=spec["sizes"], changes=spec["changes"])
        if not spec["tools_capability"]:
            server.capabilities.clear()
        prepared.append((server, spec["protocol_version"]))
    return prepared


def _router_catalog_only(prepared_servers: list[tuple[Server, str]]) -> int:
    total = 0
    for server, protocol_version in prepared_servers:
        _, transport = _make_transport(server, protocol_version)
        client = Catalog(transport)
        try:
            client.initialize()
            total += len(client.refresh())
        except ProtocolError:
            continue
    return total


def _router_baseline_only(prepared_servers: list[tuple[Server, str]]) -> int:
    total = 0
    for server, protocol_version in prepared_servers:
        tools, _ = _discover_first_page_baseline(server, protocol_version)
        total += len(tools)
    return total


def _rollout_catalog_only(
    stages: list[dict[str, Any]],
    sizes: tuple[int, ...],
    worker_count: int = 3,
    seed: int = 42,
) -> int:
    server = Server(stages[0]["tools"], sizes=sizes, changes=True)
    sessions = [server.connect() for _ in range(worker_count)]
    workers = [Catalog(sess) for sess in sessions]
    for worker in workers:
        worker.initialize()
        worker.refresh()
    for stage_idx, next_stage in enumerate(stages[1:], start=1):
        victim_idx = (stage_idx - 1 + seed) % worker_count
        victim_session = sessions[victim_idx]
        victim_worker = workers[victim_idx]
        state = {"fired": False, "event": None}

        def interrupt(req: dict[str, Any], _s=victim_session, _st=state, _t=next_stage["tools"]):
            reply = _s(req)
            if (
                isinstance(req, dict)
                and req.get("method") == "tools/list"
                and isinstance(reply, dict)
                and isinstance(reply.get("result"), dict)
                and "nextCursor" in reply["result"]
                and not _st["fired"]
            ):
                _st["fired"] = True
                _st["event"] = server.replace(_t)
            return reply

        victim_worker.transport = interrupt
        try:
            victim_worker.refresh()
        except ProtocolError:
            pass
        finally:
            victim_worker.transport = victim_session
        if state["event"] is None:
            state["event"] = server.replace(next_stage["tools"])
        for worker in workers:
            worker.notify(state["event"])
    return sum(len(worker.tools) for worker in workers)


def _rollout_baseline_only(
    stages: list[dict[str, Any]],
    sizes: tuple[int, ...],
    worker_count: int = 3,
    seed: int = 42,
) -> int:
    server = Server(stages[0]["tools"], sizes=sizes, changes=True)
    sessions = [server.connect() for _ in range(worker_count)]
    workers = [_NaiveStreamingClient(sess) for sess in sessions]
    for worker in workers:
        worker.initialize()
        worker.streaming_refresh()
    for stage_idx, next_stage in enumerate(stages[1:], start=1):
        victim_idx = (stage_idx - 1 + seed) % worker_count
        victim_session = sessions[victim_idx]
        victim_worker = workers[victim_idx]
        state = {"fired": False}

        def interrupt(req: dict[str, Any], _s=victim_session, _st=state, _t=next_stage["tools"]):
            reply = _s(req)
            if (
                isinstance(req, dict)
                and req.get("method") == "tools/list"
                and isinstance(reply, dict)
                and isinstance(reply.get("result"), dict)
                and "nextCursor" in reply["result"]
                and not _st["fired"]
            ):
                _st["fired"] = True
                server.replace(_t)
            return reply

        victim_worker.transport = interrupt
        victim_worker.streaming_refresh()
        victim_worker.transport = victim_session
        if not state["fired"]:
            server.replace(next_stage["tools"])
        for worker in workers:
            worker.streaming_refresh()
    return sum(len(worker.active_tools) for worker in workers)


def _audit_catalog_only(connectors: list[dict[str, Any]], max_pages: int) -> int:
    blocked = 0
    for spec in connectors:
        server = Server(spec["baseline_tools"], sizes=spec["sizes"], changes=True)
        session = server.connect()
        client = Catalog(session)
        client.initialize()
        client.refresh(max_pages=max(max_pages, len(spec["baseline_tools"]) + 2))
        if spec["fault"] != "cursor_cycle":
            server.replace(spec["updated_tools"])
        transport, _ = _wrap_audit_transport(session, spec["fault"], spec["updated_tools"])
        client.transport = transport
        try:
            client.refresh(max_pages=max_pages)
        except ProtocolError:
            blocked += 1
        finally:
            client.transport = session
    return blocked


def _audit_baseline_only(connectors: list[dict[str, Any]], step_cap: int) -> int:
    processed = 0
    for spec in connectors:
        server = Server(spec["baseline_tools"], sizes=spec["sizes"], changes=True)
        session = server.connect()
        client = _PermissiveClient(session)
        client.initialize()
        client.sync(step_cap=max(step_cap, len(spec["baseline_tools"]) + 2))
        if spec["fault"] != "cursor_cycle":
            server.replace(spec["updated_tools"])
        transport, _ = _wrap_audit_transport(session, spec["fault"], spec["updated_tools"])
        client.transport = transport
        client.sync(step_cap=step_cap)
        processed += 1
    return processed


def run_benchmarks(runs: int = 25, seed: int = 42, warmup: int = 3) -> dict[str, Any]:
    """Run all offline use-case benchmarks with fixture setup excluded from timed loops."""
    runs = require_int(runs, "runs", min_value=1, max_value=5000)
    seed = require_int(seed, "seed")
    warmup = require_int(warmup, "warmup", min_value=0, max_value=100)
    scale_runs = min(runs, 10)
    compare_runs = min(runs, 15)

    # --- Pre-build all fixtures outside timed loops ---
    fleet_1x = build_default_fleet(seed=seed, scale=1)
    fleet_4x = build_default_fleet(seed=seed, scale=4)
    prepared_router_servers_1x = _prepare_router_servers(fleet_1x[0])

    rollout_1x = build_default_rollout(seed=seed, scale=1)
    rollout_4x = build_default_rollout(seed=seed, scale=4)
    rollout_sizes = (2, 1, 3)

    audit_max_pages_1x = 5
    audit_max_pages_4x = 16
    audit_step_cap_1x = 20
    connectors_1x = build_default_connectors(seed=seed, scale=1, max_pages=audit_max_pages_1x)
    connectors_4x = build_default_connectors(seed=seed, scale=4, max_pages=audit_max_pages_4x)

    benchmarks: list[dict[str, Any]] = []

    # 1. Multi-Server Tool Router
    router_fn_1x = lambda: run_multi_server_tool_router(
        fleet_1x[0], fleet_1x[1], live_updates=fleet_1x[2], seed=seed
    )
    router_fn_4x = lambda: run_multi_server_tool_router(
        fleet_4x[0], fleet_4x[1], live_updates=fleet_4x[2], seed=seed
    )
    router_timing, router_out = _time_callable(router_fn_1x, runs=runs, warmup=warmup)
    router_mem = _measure_peak_memory_kb(router_fn_1x)
    router_4x_timing, _ = _time_callable(router_fn_4x, runs=scale_runs, warmup=min(warmup, 2))
    router_cat, router_cat_count = _time_callable(
        lambda: _router_catalog_only(prepared_router_servers_1x), runs=compare_runs, warmup=min(warmup, 2)
    )
    router_base, router_base_count = _time_callable(
        lambda: _router_baseline_only(prepared_router_servers_1x), runs=compare_runs, warmup=min(warmup, 2)
    )
    expected_router_cat = router_out["metrics"]["full_tools_discovered"]
    expected_router_base = router_out["metrics"]["baseline_first_page_tools"]
    if router_cat_count != expected_router_cat or router_base_count != expected_router_base:
        raise RuntimeError(
            f"Isolated router benchmark helper mismatch: got ({router_cat_count}, {router_base_count}), "
            f"expected ({expected_router_cat}, {expected_router_base})"
        )

    benchmarks.append(
        {
            "slug": ROUTER_SLUG,
            "runs": runs,
            "mean_ms": router_timing["mean_ms"],
            "p50_ms": router_timing["p50_ms"],
            "p95_ms": router_timing["p95_ms"],
            "ops_per_sec": router_timing["ops_per_sec"],
            "peak_memory_kb": router_mem,
            "baseline_comparison": {
                "catalog_mean_ms": router_cat["mean_ms"],
                "baseline_mean_ms": router_base["mean_ms"],
                "catalog_observed_count": router_cat_count,
                "baseline_observed_count": router_base_count,
                "latency_ratio_catalog_over_baseline": round(
                    router_cat["mean_ms"] / router_base["mean_ms"], 3
                ),
            },
            "scaling": {
                "scale_1x_mean_ms": router_timing["mean_ms"],
                "scale_4x_mean_ms": router_4x_timing["mean_ms"],
                "scale_4x_p95_ms": router_4x_timing["p95_ms"],
                "scale_ratio_4x_over_1x": round(
                    router_4x_timing["mean_ms"] / router_timing["mean_ms"], 3
                ),
            },
            "quality_metrics": router_out["metrics"],
        }
    )

    # 2. Zero-Downtime Catalog Rollout
    rollout_worker_count = 3
    rollout_fn_1x = lambda: run_zero_downtime_catalog_rollout(
        rollout_1x, page_sizes=rollout_sizes, worker_count=rollout_worker_count, seed=seed
    )
    rollout_fn_4x = lambda: run_zero_downtime_catalog_rollout(
        rollout_4x, page_sizes=rollout_sizes, worker_count=rollout_worker_count, seed=seed
    )
    rollout_timing, rollout_out = _time_callable(rollout_fn_1x, runs=runs, warmup=warmup)
    rollout_mem = _measure_peak_memory_kb(rollout_fn_1x)
    rollout_4x_timing, _ = _time_callable(rollout_fn_4x, runs=scale_runs, warmup=min(warmup, 2))
    rollout_cat, rollout_cat_count = _time_callable(
        lambda: _rollout_catalog_only(
            rollout_1x, rollout_sizes, worker_count=rollout_worker_count, seed=seed
        ),
        runs=compare_runs,
        warmup=min(warmup, 2),
    )
    rollout_base, rollout_base_count = _time_callable(
        lambda: _rollout_baseline_only(
            rollout_1x, rollout_sizes, worker_count=rollout_worker_count, seed=seed
        ),
        runs=compare_runs,
        warmup=min(warmup, 2),
    )
    expected_rollout_total = rollout_worker_count * rollout_out["metrics"]["final_catalog_tool_count"]
    if rollout_cat_count != expected_rollout_total or rollout_base_count != expected_rollout_total:
        raise RuntimeError(
            f"Isolated rollout benchmark helper mismatch: got ({rollout_cat_count}, {rollout_base_count}), "
            f"expected ({expected_rollout_total}, {expected_rollout_total})"
        )

    benchmarks.append(
        {
            "slug": ROLLOUT_SLUG,
            "runs": runs,
            "mean_ms": rollout_timing["mean_ms"],
            "p50_ms": rollout_timing["p50_ms"],
            "p95_ms": rollout_timing["p95_ms"],
            "ops_per_sec": rollout_timing["ops_per_sec"],
            "peak_memory_kb": rollout_mem,
            "baseline_comparison": {
                "catalog_mean_ms": rollout_cat["mean_ms"],
                "baseline_mean_ms": rollout_base["mean_ms"],
                "worker_count": rollout_worker_count,
                "catalog_observed_count": rollout_cat_count,
                "baseline_observed_count": rollout_base_count,
                "latency_ratio_catalog_over_baseline": round(
                    rollout_cat["mean_ms"] / rollout_base["mean_ms"], 3
                ),
            },
            "scaling": {
                "scale_1x_mean_ms": rollout_timing["mean_ms"],
                "scale_4x_mean_ms": rollout_4x_timing["mean_ms"],
                "scale_4x_p95_ms": rollout_4x_timing["p95_ms"],
                "scale_ratio_4x_over_1x": round(
                    rollout_4x_timing["mean_ms"] / rollout_timing["mean_ms"], 3
                ),
            },
            "quality_metrics": rollout_out["metrics"],
        }
    )

    # 3. Fault-Resilient Gateway Audit
    audit_fn_1x = lambda: run_fault_resilient_gateway_audit(
        connectors_1x, max_pages=audit_max_pages_1x, permissive_step_cap=audit_step_cap_1x, seed=seed
    )
    audit_fn_4x = lambda: run_fault_resilient_gateway_audit(
        connectors_4x, max_pages=audit_max_pages_4x, permissive_step_cap=audit_max_pages_4x + 10, seed=seed
    )
    audit_timing, audit_out = _time_callable(audit_fn_1x, runs=runs, warmup=warmup)
    audit_mem = _measure_peak_memory_kb(audit_fn_1x)
    audit_4x_timing, _ = _time_callable(audit_fn_4x, runs=scale_runs, warmup=min(warmup, 2))
    audit_cat, audit_cat_count = _time_callable(
        lambda: _audit_catalog_only(connectors_1x, audit_max_pages_1x),
        runs=compare_runs,
        warmup=min(warmup, 2),
    )
    audit_base, audit_base_count = _time_callable(
        lambda: _audit_baseline_only(connectors_1x, audit_step_cap_1x),
        runs=compare_runs,
        warmup=min(warmup, 2),
    )
    expected_audit_cat = audit_out["metrics"]["catalog_faults_blocked"]
    expected_audit_base = audit_out["metrics"]["connectors_audited"]
    if audit_cat_count != expected_audit_cat or audit_base_count != expected_audit_base:
        raise RuntimeError(
            f"Isolated audit benchmark helper mismatch: got ({audit_cat_count}, {audit_base_count}), "
            f"expected ({expected_audit_cat}, {expected_audit_base})"
        )

    benchmarks.append(
        {
            "slug": AUDIT_SLUG,
            "runs": runs,
            "mean_ms": audit_timing["mean_ms"],
            "p50_ms": audit_timing["p50_ms"],
            "p95_ms": audit_timing["p95_ms"],
            "ops_per_sec": audit_timing["ops_per_sec"],
            "peak_memory_kb": audit_mem,
            "baseline_comparison": {
                "catalog_mean_ms": audit_cat["mean_ms"],
                "baseline_mean_ms": audit_base["mean_ms"],
                "catalog_observed_count": audit_cat_count,
                "baseline_observed_count": audit_base_count,
                "latency_ratio_catalog_over_baseline": round(
                    audit_cat["mean_ms"] / audit_base["mean_ms"], 3
                ),
            },
            "scaling": {
                "scale_1x_mean_ms": audit_timing["mean_ms"],
                "scale_4x_mean_ms": audit_4x_timing["mean_ms"],
                "scale_4x_p95_ms": audit_4x_timing["p95_ms"],
                "scale_ratio_4x_over_1x": round(
                    audit_4x_timing["mean_ms"] / audit_timing["mean_ms"], 3
                ),
            },
            "quality_metrics": audit_out["metrics"],
        }
    )

    return {
        "protocol_version": VERSION,
        "seed": seed,
        "runs": runs,
        "warmup": warmup,
        "scale_runs": scale_runs,
        "compare_runs": compare_runs,
        "benchmarks": benchmarks,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m benchmarks.bench_use_cases",
        description="Run offline latency, memory, and scaling benchmarks for MCP cursor catalog use cases.",
    )
    parser.add_argument("--json", action="store_true", help="Emit structured JSON output.")
    parser.add_argument(
        "--runs",
        type=int,
        default=25,
        help="Timed iterations per use case (1..5000, default: 25).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic fixture seed (default: 42).")
    parser.add_argument(
        "--warmup",
        type=int,
        default=3,
        help="Untimed warmup iterations (0..100, default: 3).",
    )
    return parser


def _format_table(report: dict[str, Any]) -> str:
    header = (
        f"MCP Cursor Catalog Benchmarks "
        f"(runs={report['runs']}, warmup={report['warmup']}, seed={report['seed']})"
    )
    lines = [
        header,
        "=" * len(header),
        f"{'Use Case':<32} {'mean(ms)':>9} {'p50(ms)':>9} {'p95(ms)':>9} {'ops/s':>9} {'peak(KB)':>9} {'4x/1x':>7}",
        "-" * 90,
    ]
    for entry in report["benchmarks"]:
        ratio = entry["scaling"]["scale_ratio_4x_over_1x"]
        lines.append(
            f"{entry['slug']:<32} "
            f"{entry['mean_ms']:>9.4f} "
            f"{entry['p50_ms']:>9.4f} "
            f"{entry['p95_ms']:>9.4f} "
            f"{entry['ops_per_sec']:>9.2f} "
            f"{entry['peak_memory_kb']:>9.2f} "
            f"{ratio:>6.2f}x"
        )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.runs < 1 or args.runs > 5000:
        parser.error("--runs must be between 1 and 5000")
    if args.warmup < 0 or args.warmup > 100:
        parser.error("--warmup must be between 0 and 100")
    report = run_benchmarks(runs=args.runs, seed=args.seed, warmup=args.warmup)
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=True))
    else:
        print(_format_table(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
