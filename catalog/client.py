"""Build a replacement snapshot in isolation, then commit once."""
from copy import deepcopy
from itertools import count

from .server import VERSION


class ProtocolError(ValueError):
    pass


class Catalog:
    def __init__(self, transport):
        self.transport = transport
        self.ids = count(1)
        self._cache = ()
        self.ready = False
        self.changes = False

    @property
    def tools(self):
        return deepcopy(self._cache)

    def call(self, method, params):
        seq = next(self.ids)
        reply = self.transport({"jsonrpc": "2.0", "method": method,
                                "params": params, "id": seq})
        if (not isinstance(reply, dict) or reply.get("jsonrpc") != "2.0"
                or type(reply.get("id")) is not int or reply["id"] != seq):
            raise ProtocolError("Invalid response envelope or id")
        if "error" in reply:
            raise ProtocolError(str(reply["error"]))
        if not isinstance(reply.get("result"), dict):
            raise ProtocolError("Missing result")
        return reply["result"]

    def initialize(self):
        info = self.call("initialize", {
            "protocolVersion": VERSION, "capabilities": {},
            "clientInfo": {"name": "catalog", "version": "1"}})
        if info.get("protocolVersion") != VERSION:
            raise ProtocolError("Unsupported protocol version")
        if not isinstance(info.get("serverInfo"), dict):
            raise ProtocolError("Missing server info")
        caps = info.get("capabilities")
        if not isinstance(caps, dict) or "tools" not in caps or not isinstance(caps["tools"], dict):
            raise ProtocolError("Tool discovery unavailable")
        self.changes = caps["tools"].get("listChanged") is True
        self.transport({"jsonrpc": "2.0", "method": "notifications/initialized"})
        self.ready = True

    def refresh(self, max_pages=1000):
        if not self.ready:
            raise ProtocolError("Initialize first")
        if type(max_pages) is not int or max_pages < 1:
            raise ProtocolError("Page budget must be a positive integer")
        found, tokens, params = {}, set(), {}
        for _ in range(max_pages):
            result = self.call("tools/list", params)
            if not isinstance(result.get("tools"), list):
                raise ProtocolError("Invalid page")
            for tool in result["tools"]:
                name = tool.get("name") if isinstance(tool, dict) else None
                if not isinstance(name, str) or not name.strip() or name in found:
                    raise ProtocolError("Missing or duplicate tool name")
                if not isinstance(tool.get("inputSchema"), dict):
                    raise ProtocolError("Missing input schema")
                found[name] = deepcopy(tool)
            if "nextCursor" not in result:
                self._cache = tuple(found.values())
                return self.tools
            cursor = result["nextCursor"]
            if not isinstance(cursor, str) or not cursor or cursor in tokens:
                raise ProtocolError("Invalid or repeated cursor")
            tokens.add(cursor)
            params = {"cursor": cursor}
        raise ProtocolError("Page budget exceeded")

    def notify(self, event, max_pages=1000):
        if (self.ready and self.changes and isinstance(event, dict)
                and event.get("jsonrpc") == "2.0" and "id" not in event
                and event.get("method") == "notifications/tools/list_changed"):
            self.refresh(max_pages=max_pages)
            return True
        return False
