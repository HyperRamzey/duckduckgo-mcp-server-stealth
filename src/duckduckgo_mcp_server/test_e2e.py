"""End-to-end MCP protocol tests using in-memory client/server sessions."""

from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from mcp.client import Client

import duckduckgo_mcp_server.server as ddg_server
from duckduckgo_mcp_server.server import mcp as mcp_app


@pytest.fixture
def ddg_html_factory():
    """Build minimal DDG-like HTML pages."""

    def _build(results):
        items = []
        for r in results:
            snippet_html = ""
            if r.get("snippet"):
                snippet_html = f'<a class="result__snippet">{r["snippet"]}</a>'
            items.append(
                f'<div class="result">'
                f'  <h2 class="result__title"><a href="{r["href"]}">{r["title"]}</a></h2>'
                f"  {snippet_html}"
                f"</div>"
            )
        return f"<html><body>{''.join(items)}</body></html>"

    return _build


@pytest.fixture
def httpx_search_backend():
    """Force the module searcher onto the httpx backend.

    The browser backend (the default) drives a real Chromium via scrapling;
    these tests mock httpx.AsyncClient, so they must run on the httpx backend.
    """
    previous = ddg_server.searcher.backend
    ddg_server.searcher.backend = "httpx"
    try:
        yield
    finally:
        ddg_server.searcher.backend = previous


@pytest.mark.asyncio
async def test_server_lists_tools():
    async with Client(mcp_app) as client:
        tools_result = await client.list_tools()
        tool_names = {t.name for t in tools_result.tools}
        assert "search" in tool_names
        assert "expand_link" in tool_names
        assert "fetch_content" not in tool_names

        # Verify input schemas exist
        for tool in tools_result.tools:
            assert tool.input_schema is not None
            assert "properties" in tool.input_schema


@pytest.mark.asyncio
async def test_search_tool_e2e(ddg_html_factory, httpx_search_backend):
    html = ddg_html_factory([
        {"title": "E2E Result", "href": "https://e2e.example.com", "snippet": "An e2e snippet"},
    ])

    mock_resp = MagicMock(spec=httpx.Response)
    mock_resp.text = html
    mock_resp.status_code = 200
    mock_resp.raise_for_status = MagicMock()

    mock_client = AsyncMock()
    mock_client.post = AsyncMock(return_value=mock_resp)
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)

    with patch("httpx.AsyncClient", return_value=mock_client):
        async with Client(mcp_app) as client:
            result = await client.call_tool("search", {"query": "e2e test"})
            text = result.content[0].text
            assert "E2E Result" in text
            assert "https://e2e.example.com" in text


@pytest.mark.asyncio
async def test_search_tool_handles_errors(httpx_search_backend):
    mock_client = AsyncMock()
    mock_client.post = AsyncMock(side_effect=httpx.TimeoutException("timeout"))
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)

    with patch("httpx.AsyncClient", return_value=mock_client):
        async with Client(mcp_app) as client:
            result = await client.call_tool("search", {"query": "timeout test"})
            text = result.content[0].text
            # Should return a user-friendly message, not a protocol error
            assert "No results were found" in text or "error" in text.lower()


@pytest.mark.asyncio
async def test_search_tool_surfaces_challenge_distinctly(monkeypatch):
    async def challenge(*args, **kwargs):
        raise ddg_server.SearchChallengeError(
            "DuckDuckGo returned a bot-detection challenge (HTTP 202). Search is "
            "cooling down for 5m 0s; this is not an empty result set.",
            300,
        )

    monkeypatch.setattr(ddg_server.searcher, "search", challenge)
    async with Client(mcp_app) as client:
        result = await client.call_tool("search", {"query": "challenge test"})
        text = result.content[0].text
        assert "cooling down" in text
        assert "not an empty result set" in text
        assert "No results were found" not in text


@pytest.mark.asyncio
async def test_expand_link_tool_round_trips_ref_token():
    long_url = "https://example.com/" + "segment/" * 20 + "?q=1"
    token = ddg_server.links.shorten(long_url)

    async with Client(mcp_app) as client:
        result = await client.call_tool("expand_link", {"token": token})
        assert result.content[0].text == long_url

        missing = await client.call_tool("expand_link", {"token": "ref://00000000"})
        assert missing.content[0].text.startswith("Error: Unknown link reference")
