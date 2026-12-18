"""In-memory JSON-RPC transport and revisioned tool catalog."""
from collections.abc import Iterable
from copy import deepcopy
from secrets import token_urlsafe

VERSION = "2025-11-25"


def definitions(count):
    if type(count) is not int or count < 0:
        raise ValueError("Tool count must be a non-negative integer")
    return [{"name": f"forecast_{i:02d}", "inputSchema": {"type": "object"}}
            for i in range(count)]


class Server:
    """Each connection owns its own token space and initialization state."""

    def __init__(self, tools, sizes=(2, 1, 4), changes=True):
        if isinstance(sizes, (str, bytes, bytearray, dict)) or not isinstance(sizes, Iterable):
            raise ValueError("Page sizes must be positive integers")
        sizes = tuple(sizes)
        if not sizes or any(type(n) is not int or n < 1 for n in sizes):
            raise ValueError("Page sizes must be positive integers")
        self.sizes = sizes
        self.capabilities = {"tools": {"listChanged": True} if changes else {}}
        self.revision = 0
        self.replace(tools)

    def replace(self, tools):
        if isinstance(tools, (str, bytes, bytearray, dict)) or not isinstance(tools, Iterable):
            raise ValueError("Tools must be an iterable of tool definitions")
        materialized = deepcopy(list(tools))
        if any(not isinstance(t, dict) or not isinstance(t.get("name"), str) for t in materialized):
            raise ValueError("Each tool definition must be a dict with a string 'name'")
        self.tools = sorted(materialized, key=lambda t: t["name"])
        self.revision += 1
        if self.capabilities.get("tools", {}).get("listChanged"):
            return {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}

    def connect(self):
        return Session(self)


class Session:
    def __init__(self, server):
        self.server = server
        self.phase = "new"
        self.tokens = {}
        self.requests = []
        self.page_lengths = []

    def __call__(self, request):
        self.requests.append(deepcopy(request))
        if not isinstance(request, dict):
            return {"jsonrpc": "2.0", "id": None,
                    "error": {"code": -32600, "message": "Invalid request"}}
        envelope = {"jsonrpc": "2.0", "id": request.get("id")}

        def error(code, message):
            return {**envelope, "error": {"code": code, "message": message}}

        method = request.get("method")
        if request.get("jsonrpc") != "2.0" or not isinstance(method, str):
            return error(-32600, "Invalid request")
        params = request.get("params", {})
        if not isinstance(params, dict):
            return error(-32602, "Invalid params")
        if method == "initialize" and self.phase == "new":
            if not {"clientInfo", "capabilities", "protocolVersion"} <= params.keys():
                return error(-32602, "Incomplete handshake")
            self.phase = "negotiated"
            return {**envelope, "result": {
                "protocolVersion": VERSION,
                "serverInfo": {"name": "forecast", "version": "1"},
                "capabilities": deepcopy(self.server.capabilities)}}
        if method == "notifications/initialized" and self.phase == "negotiated":
            if "id" in request:
                return error(-32600, "Expected a notification")
            self.phase = "ready"
            return None
        if self.phase != "ready":
            return error(-32002, "Initialize first")
        if method != "tools/list" or "tools" not in self.server.capabilities:
            return error(-32601, "Method not found")

        revision = self.server.revision
        offset = page = 0
        if "cursor" in params:
            token = params["cursor"]
            if not isinstance(token, str) or token not in self.tokens:
                return error(-32602, "Unknown cursor")
            expected, offset, page = self.tokens[token]
            if expected != revision:
                return error(-32602, "Expired cursor")
        sizes = self.server.sizes
        end = offset + sizes[page % len(sizes)]
        tools = deepcopy(self.server.tools[offset:end])
        self.page_lengths.append(len(tools))
        result = {"tools": tools}
        if end < len(self.server.tools):
            token = token_urlsafe(16)
            self.tokens[token] = revision, end, page + 1
            result["nextCursor"] = token
        return {**envelope, "result": result}
