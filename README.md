# MCP cursor catalog

A client that reads one page discovers only two of seven forecast tools in this example. The client here follows the server's opaque cursor across pages of 2, 1 and 4 tools. It publishes the complete set only after the final response arrives.

## Quickstart

Use Python 3.10 or newer from the project root. Everything runs in memory with the standard library. No network, model or API key is involved.

```sh
python -m catalog
python -m unittest discover -v
```

The demo prints the first-page and complete counts, then replaces the catalog with five tools and handles a change notification.

## Protocol flow

![After initialization the catalog builds a fresh snapshot page by page and publishes only a complete valid result.](docs/architecture.svg)

The client supports the **2025-11-25** handshake. An empty tools capability still enables discovery. Change notifications require explicit support. Each session owns its tokens, and a catalog edit invalidates tokens from previous revisions. The fixture returns error `-32602` for stale or foreign tokens. A subsequent refresh starts at the beginning.

The token map and variable page boundaries are example server policies. The client makes no assumptions about token format or page length. A repeated token, invalid response ID, duplicate name or page budget failure leaves the previous snapshot intact. The transport is synchronous and intentionally limited to discovery.

## Practical Use Cases

Three offline scenarios under `use_cases/` exercise `Catalog`, `Server`, `Session`, and `ProtocolError` across real multi-server, rolling-deployment, and untrusted-connector workflows:

1. **Multi-Server Agent Tool Registry & Capability-Aware Routing** (`use_cases/multi_server_tool_router.py`): Connects to five heterogeneous MCP servers with variable page sizes, quarantines endpoints with unsupported protocol versions or missing `tools` capabilities during `Catalog.initialize()`, traverses all cursor pages with `Catalog.refresh()`, applies `Catalog.notify()` only for endpoints that negotiated `listChanged`, and compares task routing against a first-page-only baseline (22 vs. 6 tools discovered; 12/12 vs. 3/12 tasks resolved).
2. **Zero-Downtime Rolling Tool Deployments with Mid-Page Revision Recovery** (`use_cases/zero_downtime_catalog_rollout.py`): Rolls three tool revisions (`v1.0` -> `v2.0` -> `v3.0`) across three concurrent worker sessions while `Server.replace()` fires mid-pagination, verifies `-32602` expired-cursor rollback preserves complete tool definitions across matched 3-worker fleets (0/11 vs. 2/11 fleet-wide torn snapshots; 0/2 vs. 2/2 torn on interrupted sessions), validates cross-session cursor rejection (`-32602`), and recovers all workers via `notifications/tools/list_changed`.
3. **Untrusted Third-Party MCP Connector Compliance & Fault-Resilience Audit** (`use_cases/fault_resilient_gateway_audit.py`): Audits six external connector profiles covering cursor cycles, cross-page duplicate tool shadowing, JSON-RPC response-ID desync, missing `inputSchema`, and page-budget overruns (`max_pages=5`) against a permissive baseline capped at `permissive_step_cap=20` (5/5 faults blocked and 5/5 prior snapshots preserved intact vs. 0/5 blocked and 5/5 diverged/corrupted, saving 22 pagination requests, including 18 from short-circuiting the repeating cursor cycle), plus live deep-copy cache-isolation checks.

```sh
python -m use_cases
python -m use_cases --json
python -m use_cases --use-case multi_server_tool_router --json
```

## Benchmarks

Run the offline benchmark suite (uses `time.perf_counter()` with fixture construction excluded from timed loops, isolated `tracemalloc` peak memory passes, 1x vs. 4x workload scaling, and deterministic quality metrics):

```sh
python -m benchmarks.bench_use_cases
python -m benchmarks.bench_use_cases --json --runs 25 --seed 42
```

Measured locally on Python 3.13 (Windows, `runs=25`, `warmup=3`, `seed=42`, offline standard library):

| Use Case | Mean (ms) | p50 (ms) | p95 (ms) | Ops/sec | Peak Memory (KB) | 4x/1x Scale | Key Outcome vs. Baseline |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `multi_server_tool_router` | 2.27 | 2.26 | 2.29 | 441.4 | 204.2 | 3.56x | 100% vs. 25% tasks resolved (4.06x isolated catalog/first-page latency) |
| `zero_downtime_catalog_rollout` | 5.63 | 5.54 | 6.19 | 177.6 | 184.5 | 3.82x | 0/11 vs. 2/11 torn snapshots, 0/2 vs. 2/2 on victim (1.69x isolated 3-worker latency) |
| `fault_resilient_gateway_audit` | 4.90 | 4.42 | 6.02 | 204.2 | 139.4 | 2.78x | 5/5 vs. 0/5 faults blocked, 22 fewer requests at cap=20 (0.80x isolated latency) |

`Mean (ms)`, `p50`, `p95`, `Ops/sec`, and `Peak Memory (KB)` measure the full end-to-end dual-path use-case runner (`Catalog` + baseline comparison + report assembly) with scenario fixtures pre-built outside the timed loop. The parenthetical latency ratios come from the behaviorally verified isolated `Catalog`-only vs. baseline-only loops (`baseline_comparison` in `--json`), using pre-built read-only `Server` instances for `multi_server_tool_router`, matched 3-worker fleets (`worker_count=3`) for `zero_downtime_catalog_rollout`, and `permissive_step_cap=20` (including one 8-tool policy page-budget overrun against `max_pages=5`) for `fault_resilient_gateway_audit`. Timings vary by CPU speed and OS load; all `quality_metrics` are deterministic for a given `--seed`.

## Code map

| File | Responsibility |
| --- | --- |
| `catalog/__init__.py` | Declares the protocol example package. |
| `catalog/server.py` | Owns tools, session state, opaque cursors and JSON-RPC responses. |
| `catalog/client.py` | Negotiates support, traverses results, validates replies and swaps snapshots. |
| `catalog/__main__.py` | Connects both ends and demonstrates a catalog update. |
| `use_cases/__init__.py` | Exports the practical use-case registry and runners. |
| `use_cases/__main__.py` | CLI runner supporting text and `--json` output across all use cases. |
| `use_cases/_validation.py` | Shared input validation, defensive copying and MCP tool-schema helpers. |
| `use_cases/multi_server_tool_router.py` | Multi-server discovery, capability quarantine, routing and live change sync. |
| `use_cases/zero_downtime_catalog_rollout.py` | Concurrent rolling updates, mid-page cursor recovery and session isolation. |
| `use_cases/fault_resilient_gateway_audit.py` | Untrusted connector protocol-fault compliance audit and cache isolation. |
| `benchmarks/__init__.py` | Exports the offline benchmark harness. |
| `benchmarks/bench_use_cases.py` | Wall-clock timing, isolated memory, 4x scaling and baseline benchmarks. |
| `tests/__init__.py` | Enables test discovery. |
| `tests/test_catalog.py` | Exercises valid discovery, malformed replies, isolation and interrupted refresh. |
| `tests/test_use_cases.py` | End-to-end invariants, baseline differentiation, edge cases, determinism and CLI tests. |

## References

MCP specification, 2025-11-25 — [Pagination](https://modelcontextprotocol.io/specification/2025-11-25/server/utilities/pagination), [Lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) and [Tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools).
