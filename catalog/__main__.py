"""Compare first-page discovery with a full traversal."""
from .client import Catalog
from .server import Server, definitions


def main():
    server = Server(definitions(7))
    session = server.connect()
    catalog = Catalog(session)
    catalog.initialize()
    catalog.refresh()
    print(f"First page: {session.page_lengths[0]} | Full catalog: {len(catalog.tools)}")
    print("Page sizes:", session.page_lengths)
    catalog.notify(server.replace(definitions(5)))
    print("After list change:", ", ".join(t["name"] for t in catalog.tools))


if __name__ == "__main__":
    main()
