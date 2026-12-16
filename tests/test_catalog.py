import unittest

from catalog.client import Catalog, ProtocolError
from catalog.server import Server, definitions


def start(session):
    client = Catalog(session)
    client.initialize()
    return client


class CatalogTests(unittest.TestCase):
    def test_negotiation_and_paging(self):
        session = Server(definitions(7)).connect()
        client = start(session)
        self.assertEqual(list(client.refresh()), definitions(7))
        self.assertEqual(session.page_lengths, [2, 1, 4])
        self.assertNotIn("id", session.requests[1])
        self.assertNotIn("cursor", session.requests[2]["params"])
        self.assertTrue(all(set(r["params"]) == {"cursor"} for r in session.requests[3:]))

    def test_empty_one_page_and_empty_capability(self):
        for n in (0, 1, 2):
            session = Server(definitions(n), changes=False).connect()
            client = start(session)
            self.assertEqual(list(client.refresh()), definitions(n))
            self.assertFalse(client.notify({"jsonrpc":"2.0", "method":"notifications/tools/list_changed"}))

    def test_reject_missing_capability(self):
        server = Server([])
        server.capabilities.clear()
        with self.assertRaises(ProtocolError):
            start(server.connect())

    def test_incompatible_version(self):
        session = Server([]).connect()

        def incompatible(request):
            reply = session(request)
            reply["result"]["protocolVersion"] = "unavailable"
            return reply

        with self.assertRaises(ProtocolError):
            start(incompatible)
        self.assertEqual(len(session.requests), 1)

    def test_cross_session_token(self):
        server = Server(definitions(3))
        left, right = start(server.connect()), start(server.connect())
        token = left.call("tools/list", {})["nextCursor"]
        with self.assertRaisesRegex(ProtocolError, "-32602"):
            right.call("tools/list", {"cursor": token})

    def test_cycle(self):
        session = Server(definitions(3)).connect()
        client = start(session)
        client.transport = lambda req: {"jsonrpc": "2.0", "id": req["id"],
                                        "result": {"tools": [], "nextCursor": "a + b%!"}}
        with self.assertRaisesRegex(ProtocolError, "repeated"):
            client.refresh()

    def test_wrong_id(self):
        client = start(Server([]).connect())
        client.transport = lambda req: {"jsonrpc":"2.0", "id":0, "result":{"tools":[]}}
        with self.assertRaisesRegex(ProtocolError, "id"):
            client.refresh()

    def test_duplicate_names(self):
        client = start(Server(definitions(1) * 2, sizes=(1,)).connect())
        with self.assertRaisesRegex(ProtocolError, "duplicate"):
            client.refresh()

    def test_page_budget(self):
        client = start(Server(definitions(7)).connect())
        with self.assertRaisesRegex(ProtocolError, "budget"):
            client.refresh(2)
        self.assertEqual(client.tools, ())

    def test_mid_page_revision_and_recovery(self):
        server = Server(definitions(3))
        session = server.connect()
        client = start(session)
        original = client.refresh()

        def mutate(request):
            reply = session(request)
            if not request["params"]:
                server.replace(definitions(5))
            return reply

        client.transport = mutate
        with self.assertRaisesRegex(ProtocolError, "-32602"):
            client.refresh()
        self.assertEqual(client.tools, original)
        client.transport = session
        self.assertTrue(client.notify(server.replace(definitions(4))))
        self.assertEqual(list(client.tools), definitions(4))

    def test_cache_isolation(self):
        client = start(Server(definitions(1)).connect())
        returned = client.refresh()
        returned[0]["name"] = "changed"
        self.assertEqual(client.tools[0]["name"], "forecast_00")
