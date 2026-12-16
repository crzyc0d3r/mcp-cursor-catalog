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

```mermaid
flowchart TD
    A[Initialize client and server] --> B{Version and tools supported?}
    B -->|No| C[Stop]
    B -->|Yes| D[Notify initialized]
    D --> E[Start a fresh snapshot]
    E --> F[Request next page]
    F --> G{Valid reply?}
    G -->|No| H[Keep previous snapshot]
    G -->|Yes| I{Cursor present?}
    I -->|Yes| F
    I -->|No| J[Replace catalog]
    J -->|List changed| E
```

The client supports the **2025-11-25** handshake. An empty tools capability still enables discovery. Change notifications require explicit support. Each session owns its tokens, and a catalog edit invalidates tokens from previous revisions. The fixture returns error `-32602` for stale or foreign tokens. A subsequent refresh starts at the beginning.

The token map and variable page boundaries are example server policies. The client makes no assumptions about token format or page length. A repeated token, invalid response ID, duplicate name or page budget failure leaves the previous snapshot intact. The transport is synchronous and intentionally limited to discovery.

## Code map

| File | Responsibility |
| --- | --- |
| `catalog/__init__.py` | Declares the protocol example package. |
| `catalog/server.py` | Owns tools, session state, opaque cursors and JSON-RPC responses. |
| `catalog/client.py` | Negotiates support, traverses results, validates replies and swaps snapshots. |
| `catalog/__main__.py` | Connects both ends and demonstrates a catalog update. |
| `tests/__init__.py` | Enables test discovery. |
| `tests/test_catalog.py` | Exercises valid discovery, malformed replies, isolation and interrupted refresh. |

## References

MCP specification, 2025-11-25 — [Pagination](https://modelcontextprotocol.io/specification/2025-11-25/server/utilities/pagination), [Lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) and [Tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools).
