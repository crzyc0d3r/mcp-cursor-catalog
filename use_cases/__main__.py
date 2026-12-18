"""CLI entrypoint for running all practical MCP cursor catalog use cases."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
import sys

from . import USE_CASE_REGISTRY, run_all_use_cases


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m use_cases",
        description="Run practical offline MCP cursor catalog use cases.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit structured JSON output.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic seed for scenario ordering (default: 42).",
    )
    parser.add_argument(
        "--use-case",
        choices=[entry["slug"] for entry in USE_CASE_REGISTRY],
        default=None,
        help="Run a single use case by slug.",
    )
    return parser


def _format_text(payload: dict) -> str:
    lines: list[str] = ["MCP Cursor Catalog - Practical Use Cases"]
    lines.append("=" * 56)
    for entry in payload["use_cases"]:
        lines.append(f"[{entry['slug']}] {entry['title']}")
        lines.append(f"  Summary: {entry['summary']}")
        metrics = entry["metrics"]
        for key in sorted(metrics):
            lines.append(f"  - {key}: {metrics[key]}")
        lines.append("")
    return "\n".join(lines).rstrip()


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    payload = run_all_use_cases(seed=args.seed, only=args.use_case)
    if args.json:
        print(json.dumps(payload, indent=2, ensure_ascii=True))
    else:
        print(_format_text(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
