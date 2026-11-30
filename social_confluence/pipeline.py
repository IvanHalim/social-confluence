from .models import Page


async def collect(store,connector,max_pages=5,fresh=False):
    if type(max_pages) is not int or max_pages < 1:
        raise ValueError("max_pages must be a positive integer")
    if fresh:store.fresh_scan(connector.source)
    reports = []
    visited = set()
    for _ in range(max_pages):
        state = store.checkpoint(connector.source)
        if state["complete"]:break
        if state["cursor"] in visited:
            raise ValueError("Pagination cursor cycle detected")
        visited.add(state["cursor"])
        page = await connector.fetch(state["cursor"])
        if page.source != connector.source or page.cursor != state["cursor"]:
            raise ValueError("Connector returned the wrong source or cursor")
        reports.append(store.apply(page,expected_revision=state["revision"]))
    return reports


def replay(store,pages=None):
    """Rebuild serving data without asserting that API cursors remain resumable."""
    return [store.apply(page,advance=False) for page in (pages if pages is not None else store.archive.pages())]
