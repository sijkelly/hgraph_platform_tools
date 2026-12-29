"""Checks on the installed third-party packages."""


def test_hgraph_web_matches_hgraph():
    """hgraph-web is compiled against hgraph and fails to import when their versions drift apart."""
    import hgraph_web  # noqa: F401
