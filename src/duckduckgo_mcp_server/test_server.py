import asyncio
import os
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import AsyncMock, patch, MagicMock
import unittest

import httpx
from bs4 import BeautifulSoup
from starlette.routing import Route as StarletteRoute

import duckduckgo_mcp_server.server
from duckduckgo_mcp_server.server import _build_transport_security

from duckduckgo_mcp_server.server import (
    RateLimiter,
    TokenBucketLimiter,
    HostRateLimiter,
    TTLCache,
    DuckDuckGoSearcher,
    SafeSearchMode,
    SearchResult,
    SUPPORTED_FETCH_BACKENDS,
    SUPPORTED_RATE_STRATEGIES,
    WebContentFetcher,
    BlockedURLError,
    _validate_public_url,
    _is_search_block,
    _is_blocked_search_body,
    _is_ddg_challenge,
    _is_spa_no_results,
    _zero_results_page,
    _phrase_quoted,
    _dequote_query,
    _serp_text,
    _parse_search_results,
    _parse_spa_search_results,
    _browser_page_setup,
    _log_search_outcome,
    _default_browser_data_dir,
    _default_browser_profile_dir,
    _resolve_browsers_path,
    _patchright_chromium_spec,
    _is_patchright_chromium_installed,
    _is_missing_browser_error,
    _manual_browser_install_command,
    _is_pid_running_chromium_for_profile,
    _cleanup_stale_profile_locks,
    _prune_obsolete_chromium_dirs,
    _terminate_subprocess,
    _mcp_lifespan,
    SearchChallengeError,
    SearchBackendError,
    _resolve_ssl_verify,
    _retry_after_seconds,
    make_rate_limiter,
    LinkRegistry,
    is_ref_token,
    DEFAULT_REF_URL_THRESHOLD,
    _normalize_cache_url,
    _content_cache_key,
    _html_to_text,
    _env_int,
    SUPPORTED_PARSE_MODES,
    _safe_markdown_href,
)

try:
    import curl_cffi  # noqa: F401
    HAS_CURL_CFFI = True
except ImportError:
    HAS_CURL_CFFI = False


class DummyCtx:
    async def info(self, message):
        return None

    async def error(self, message):
        return None


class RecordingCtx(DummyCtx):
    """Captures what the server told the client, so log wording can be asserted."""

    def __init__(self):
        self.infos = []
        self.errors = []

    async def info(self, message):
        self.infos.append(message)

    async def error(self, message):
        self.errors.append(message)


class TestRateLimiter(unittest.TestCase):
    def test_acquire_removes_expired_entries(self):
        limiter = RateLimiter(requests_per_minute=1)
        limiter.requests.append(datetime.now() - timedelta(minutes=2))

        asyncio.run(limiter.acquire())

        self.assertEqual(len(limiter.requests), 1)
        self.assertLess((datetime.now() - limiter.requests[0]).total_seconds(), 1.0)


class TestRateLimiterEdgeCases(unittest.TestCase):
    def test_acquire_blocks_when_at_capacity(self):
        limiter = RateLimiter(requests_per_minute=2)
        now = datetime.now()
        limiter.requests = [now - timedelta(seconds=10), now - timedelta(seconds=5)]

        async def fake_sleep(seconds):
            # Advance the window the same way a real wait would.
            limiter.requests = [
                t - timedelta(seconds=seconds + 0.1) for t in limiter.requests
            ]

        with patch("asyncio.sleep", side_effect=fake_sleep) as mock_sleep:
            asyncio.run(limiter.acquire())
            mock_sleep.assert_called()
            wait_time = mock_sleep.call_args_list[0][0][0]
            self.assertGreater(wait_time, 40)
            self.assertLessEqual(wait_time, 60)
            # Recorded after the wait, so we stay at the cap instead of rpm+1.
            self.assertEqual(len(limiter.requests), 2)

    def test_acquire_allows_after_window_expires(self):
        limiter = RateLimiter(requests_per_minute=2)
        limiter.requests = [
            datetime.now() - timedelta(seconds=61),
            datetime.now() - timedelta(seconds=61),
        ]

        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            asyncio.run(limiter.acquire())
            mock_sleep.assert_not_called()


class TestTokenBucketAndHostLimits(unittest.TestCase):
    def test_make_rate_limiter_strategies(self):
        self.assertEqual(SUPPORTED_RATE_STRATEGIES, ("sliding", "token_bucket"))
        self.assertIsInstance(make_rate_limiter("sliding", 10), RateLimiter)
        self.assertIsInstance(make_rate_limiter("token_bucket", 10), TokenBucketLimiter)
        with self.assertRaises(ValueError):
            make_rate_limiter("bogus", 10)

    def test_token_bucket_allows_burst_without_sleep(self):
        limiter = TokenBucketLimiter(requests_per_minute=30, burst=2)
        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            asyncio.run(limiter.acquire())
            asyncio.run(limiter.acquire())
            mock_sleep.assert_not_called()

    def test_token_bucket_sleeps_when_empty(self):
        limiter = TokenBucketLimiter(requests_per_minute=30, burst=1)
        asyncio.run(limiter.acquire())
        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            asyncio.run(limiter.acquire())
            mock_sleep.assert_called_once()
            self.assertGreater(mock_sleep.call_args[0][0], 0)

    def test_host_limiter_isolates_hosts(self):
        limiter = HostRateLimiter("sliding", requests_per_minute=1)

        async def fake_sleep(seconds):
            # Age past the 60s window so wait-then-record can take a slot.
            extra = max(seconds, 0) + 0.1
            for child in limiter._limiters.values():
                if hasattr(child, "requests"):
                    child.requests = [t - timedelta(seconds=extra) for t in child.requests]

        with patch("asyncio.sleep", side_effect=fake_sleep) as mock_sleep:
            asyncio.run(limiter.acquire("https://a.example/1"))
            asyncio.run(limiter.acquire("https://b.example/1"))
            mock_sleep.assert_not_called()
            asyncio.run(limiter.acquire("https://a.example/2"))
            mock_sleep.assert_called()

    def test_host_limiter_evicts_idle_hosts(self):
        limiter = HostRateLimiter("sliding", requests_per_minute=5)
        asyncio.run(limiter.acquire("https://a.example/1"))
        asyncio.run(limiter.acquire("https://b.example/1"))
        self.assertEqual(set(limiter._limiters), {"a.example", "b.example"})
        # Age a.example's only request out of the window; the next acquire prunes it.
        limiter._limiters["a.example"].requests = [datetime.now() - timedelta(seconds=61)]
        asyncio.run(limiter.acquire("https://c.example/1"))
        self.assertNotIn("a.example", limiter._limiters)
        self.assertIn("b.example", limiter._limiters)
        self.assertIn("c.example", limiter._limiters)

    def test_token_bucket_idle_after_refill(self):
        limiter = TokenBucketLimiter(requests_per_minute=60, burst=1)
        asyncio.run(limiter.acquire())
        self.assertFalse(limiter.idle())
        limiter.updated -= 5  # pretend 5s passed: refills the single-token bucket
        self.assertTrue(limiter.idle())

    def test_fetcher_host_limiter_off_by_default(self):
        self.assertIsNone(WebContentFetcher().host_limiter)
        self.assertIsNotNone(WebContentFetcher(host_requests_per_minute=5).host_limiter)

    def test_retry_after_seconds(self):
        self.assertEqual(_retry_after_seconds({"retry-after": "5"}), 5.0)
        self.assertIsNone(_retry_after_seconds({"retry-after": "Fri, 01 Jan 2030"}))
        self.assertIsNone(_retry_after_seconds({}))

    def test_search_retries_once_on_429(self):
        searcher = DuckDuckGoSearcher(backend="httpx")
        html = "<html><body></body></html>"
        blocked = MagicMock(spec=httpx.Response)
        blocked.status_code = 429
        blocked.headers = {"retry-after": "1"}
        blocked.raise_for_status = MagicMock(
            side_effect=httpx.HTTPStatusError("429", request=MagicMock(), response=blocked)
        )
        ok = MagicMock(spec=httpx.Response)
        ok.status_code = 200
        ok.text = html
        ok.raise_for_status = MagicMock()

        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=[blocked, ok])
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client), \
             patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            status, body = asyncio.run(searcher._request_httpx({"q": "x"}))

        self.assertEqual(status, 200)
        self.assertEqual(body, html)
        self.assertEqual(mock_client.post.call_count, 2)
        mock_sleep.assert_called_once()

    def test_main_parses_rate_limit_flags(self):
        with patch.object(
            sys,
            "argv",
            [
                "duckduckgo-mcp-server",
                "--rate-limit-strategy",
                "token_bucket",
                "--search-rpm",
                "12",
            ],
        ), patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
            duckduckgo_mcp_server.server.main()
            mock_mcp.run.assert_called_once()
        self.assertIsInstance(
            duckduckgo_mcp_server.server.searcher.rate_limiter, TokenBucketLimiter
        )
        self.assertEqual(
            duckduckgo_mcp_server.server.searcher.rate_limiter.requests_per_minute, 12
        )


class TestTTLCache(unittest.TestCase):
    def test_get_returns_none_when_empty(self):
        cache = TTLCache(ttl_seconds=60, max_entries=8)
        self.assertIsNone(cache.get("missing"))

    def test_round_trip(self):
        cache = TTLCache(ttl_seconds=60, max_entries=8)
        cache.set("k", "v")
        self.assertEqual(cache.get("k"), "v")

    def test_expired_entry_is_a_miss(self):
        cache = TTLCache(ttl_seconds=10, max_entries=8)
        cache.set("k", "v")
        with patch("duckduckgo_mcp_server.server.time.monotonic", return_value=time.monotonic() + 11):
            self.assertIsNone(cache.get("k"))
        self.assertEqual(len(cache), 0)

    def test_zero_ttl_disables_cache(self):
        cache = TTLCache(ttl_seconds=0, max_entries=8)
        self.assertFalse(cache.enabled)
        cache.set("k", "v")
        self.assertIsNone(cache.get("k"))

    def test_zero_max_entries_disables_cache(self):
        cache = TTLCache(ttl_seconds=60, max_entries=0)
        self.assertFalse(cache.enabled)
        cache.set("k", "v")
        self.assertIsNone(cache.get("k"))

    def test_lru_evicts_oldest(self):
        cache = TTLCache(ttl_seconds=60, max_entries=2)
        cache.set("a", 1)
        cache.set("b", 2)
        cache.set("c", 3)
        self.assertIsNone(cache.get("a"))
        self.assertEqual(cache.get("b"), 2)
        self.assertEqual(cache.get("c"), 3)

    def test_get_refreshes_lru_order(self):
        cache = TTLCache(ttl_seconds=60, max_entries=2)
        cache.set("a", 1)
        cache.set("b", 2)
        self.assertEqual(cache.get("a"), 1)  # a becomes most recently used
        cache.set("c", 3)
        self.assertEqual(cache.get("a"), 1)
        self.assertIsNone(cache.get("b"))
        self.assertEqual(cache.get("c"), 3)

    def test_normalize_cache_url_drops_fragment_and_default_port(self):
        self.assertEqual(
            _normalize_cache_url("HTTPS://Example.COM:443/path#frag"),
            "https://example.com/path",
        )
        self.assertEqual(
            _normalize_cache_url("http://example.com:8080/x?q=1"),
            "http://example.com:8080/x?q=1",
        )

    def test_content_cache_key_includes_backend(self):
        key = _content_cache_key("https://Example.com/a#x", "httpx")
        self.assertEqual(key, ("https://example.com/a", "httpx", "text"))
        self.assertEqual(
            _content_cache_key("https://Example.com/a#x", "httpx", "markdown"),
            ("https://example.com/a", "httpx", "markdown"),
        )

    def test_html_to_text_strips_chrome(self):
        html = (
            "<html><body><nav>Nav</nav><h1>Title</h1>"
            "<script>alert(1)</script><p>Body</p><footer>Foot</footer></body></html>"
        )
        text = _html_to_text(html)
        self.assertIn("Title", text)
        self.assertIn("Body", text)
        self.assertNotIn("Nav", text)
        self.assertNotIn("alert", text)
        self.assertNotIn("Foot", text)

    def test_env_int_defaults_on_bad_input(self):
        with patch.dict(os.environ, {"DDG_CACHE_TTL": "nope"}, clear=False):
            self.assertEqual(_env_int("DDG_CACHE_TTL", 300), 300)
        with patch.dict(os.environ, {"DDG_CACHE_TTL": "-5"}, clear=False):
            self.assertEqual(_env_int("DDG_CACHE_TTL", 300), 300)
        with patch.dict(os.environ, {"DDG_CACHE_TTL": "12"}, clear=False):
            self.assertEqual(_env_int("DDG_CACHE_TTL", 300), 12)


_LONG_URL = "https://example.com/articles/2026/09/04/" + "a-very-long-slug-" * 8 + "?utm_source=x&utm_medium=y"


class TestLinkRegistry(unittest.TestCase):
    def test_shorten_is_stable_and_round_trips(self):
        reg = LinkRegistry()
        token = reg.shorten(_LONG_URL)
        self.assertTrue(token.startswith("ref://"))
        self.assertEqual(len(token), len("ref://") + 8)
        self.assertEqual(reg.shorten(_LONG_URL), token)
        self.assertEqual(len(reg), 1)
        self.assertEqual(reg.resolve(token), _LONG_URL)
        # Bare id, mixed case, and a trailing slash all resolve.
        bare = token[len("ref://"):]
        self.assertEqual(reg.resolve(bare), _LONG_URL)
        self.assertEqual(reg.resolve("REF://" + bare.upper() + "/"), _LONG_URL)

    def test_resolve_unknown_returns_none(self):
        reg = LinkRegistry()
        self.assertIsNone(reg.resolve("ref://deadbeef"))
        self.assertIsNone(reg.resolve(""))
        self.assertIsNone(reg.resolve("https://example.com"))

    def test_collision_extends_id(self):
        reg = LinkRegistry()
        token = reg.shorten(_LONG_URL)
        key = token[len("ref://"):]
        # Simulate another URL already owning the 8-char prefix.
        reg._urls.clear()
        reg._urls[key] = "https://other.example/"
        longer = reg.shorten(_LONG_URL)
        self.assertNotEqual(longer, token)
        self.assertTrue(longer[len("ref://"):].startswith(key))
        self.assertEqual(reg.resolve(longer), _LONG_URL)
        self.assertEqual(reg.resolve(token), "https://other.example/")

    def test_lru_eviction(self):
        reg = LinkRegistry(max_entries=2)
        t1 = reg.shorten("https://one.example/" + "x" * 50)
        t2 = reg.shorten("https://two.example/" + "x" * 50)
        reg.resolve(t1)  # t1 becomes most recently used
        reg.shorten("https://three.example/" + "x" * 50)
        self.assertIsNotNone(reg.resolve(t1))
        self.assertIsNone(reg.resolve(t2))
        self.assertEqual(len(reg), 2)

    def test_is_ref_token(self):
        self.assertTrue(is_ref_token("ref://abc"))
        self.assertTrue(is_ref_token("  REF://abc"))
        self.assertFalse(is_ref_token("https://example.com"))
        self.assertFalse(is_ref_token(""))


class TestRefLinksInToolOutput(unittest.TestCase):
    def test_format_results_shortens_only_long_urls(self):
        reg = LinkRegistry()
        searcher = DuckDuckGoSearcher(ref_url_threshold=60, link_registry=reg)
        results = [
            SearchResult(title="Short", link="https://example.com/a", snippet="s", position=1),
            SearchResult(title="Long", link=_LONG_URL, snippet="l", position=2),
        ]
        out = searcher.format_results_for_llm(results)
        self.assertIn("URL: https://example.com/a", out)
        self.assertNotIn(_LONG_URL, out)
        self.assertIn("URL: ref://", out)
        self.assertIn("expand_link", out)
        token = next(w for w in out.split() if w.startswith("ref://"))
        self.assertEqual(reg.resolve(token), _LONG_URL)

    def test_default_threshold_and_disable(self):
        self.assertEqual(DuckDuckGoSearcher().ref_url_threshold, DEFAULT_REF_URL_THRESHOLD)
        reg = LinkRegistry()
        searcher = DuckDuckGoSearcher(ref_url_threshold=0, link_registry=reg)
        out = searcher.format_results_for_llm(
            [SearchResult(title="Long", link=_LONG_URL, snippet="l", position=1)]
        )
        self.assertIn(_LONG_URL, out)
        self.assertEqual(len(reg), 0)

    def test_fetch_and_parse_resolves_ref_token(self):
        reg = LinkRegistry()
        token = reg.shorten(_LONG_URL)
        fetcher = WebContentFetcher(backend="httpx", link_registry=reg)
        seen = {}

        async def fake_httpx(url):
            seen["url"] = url
            return "<html><body><p>Resolved page</p></body></html>"

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx):
            result = asyncio.run(fetcher.fetch_and_parse(token, DummyCtx()))

        self.assertEqual(seen["url"], _LONG_URL)
        self.assertIn("Resolved page", result)

    def test_fetch_and_parse_unknown_ref_token_does_not_fetch(self):
        fetcher = WebContentFetcher(backend="httpx", link_registry=LinkRegistry())
        with patch.object(fetcher, "_fetch_httpx", new_callable=AsyncMock) as mock_fetch:
            result = asyncio.run(fetcher.fetch_and_parse("ref://deadbeef", DummyCtx()))
        mock_fetch.assert_not_called()
        self.assertTrue(result.startswith("Error: Unknown link reference 'ref://deadbeef'"))

    def test_main_parses_ref_url_threshold_flag(self):
        with patch.object(sys, "argv", ["duckduckgo-mcp-server", "--ref-url-threshold", "0"]), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
            duckduckgo_mcp_server.server.main()
            mock_mcp.run.assert_called_once()
        self.assertEqual(duckduckgo_mcp_server.server.searcher.ref_url_threshold, 0)
        with patch.object(sys, "argv", ["duckduckgo-mcp-server", "--ref-url-threshold", "-1"]), \
             patch("duckduckgo_mcp_server.server.mcp"):
            with self.assertRaises(SystemExit):
                duckduckgo_mcp_server.server.main()


class TestDuckDuckGoSearcher(unittest.TestCase):
    def test_format_results_for_llm_populates_entries(self):
        searcher = DuckDuckGoSearcher()
        results = [
            SearchResult(
                title="First Result",
                link="https://example.com/first",
                snippet="Snippet one",
                position=1,
            ),
            SearchResult(
                title="Second Result",
                link="https://example.com/second",
                snippet="Snippet two",
                position=2,
            ),
        ]

        formatted = searcher.format_results_for_llm(results)

        self.assertIn("Found 2 search results", formatted)
        self.assertIn("1. First Result", formatted)
        self.assertIn("URL: https://example.com/first", formatted)

    def test_format_results_for_llm_handles_empty(self):
        searcher = DuckDuckGoSearcher()

        formatted = searcher.format_results_for_llm([])

        self.assertIn("No results were found", formatted)


def _make_ddg_html(results):
    """Build a minimal DDG-like HTML page with the given result dicts."""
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


# Measured on a live html.duckduckgo.com response: a query containing a double quote is
# answered with this ~6.7 KB page. Note that it does carry one .result container, which is
# why "no .result nodes" is not the same signal as "this page says it found nothing".
def _make_no_results_html(query):
    return (
        "<html><body><div class='result'>"
        "<div class='no-results'>No results found for " + query + ""
        "<p>Suggestions: Check spelling. Try related keywords. Remove unsupported "
        "punctuation.</p></div></div></body></html>"
    )


FIXTURES_DIR = os.path.join(os.path.dirname(__file__), "fixtures")


def _load_fixture(name):
    """Read a committed fixture; a missing fixture raises (never skips)."""
    with open(os.path.join(FIXTURES_DIR, name), encoding="utf-8") as f:
        return f.read()


def _make_spa_ddg_html(results):
    """Build rendered duckduckgo.com SPA result markup."""
    items = []
    for r in results:
        items.append(
            f'<article data-testid="result">'
            f'<h2><a data-testid="result-title-a" href="{r.get("href", "https://example.com")}">{r["title"]}</a></h2>'
            f'<div data-result="snippet">{r.get("snippet", "")}</div>'
            f"</article>"
        )
    return f"<html><body>{''.join(items)}</body></html>"


def _spa_response(html_content, status=200, url="https://duckduckgo.com/?q=x&ia=web"):
    return MagicMock(status=status, html_content=html_content, url=url)


class FakeBrowserSession:
    """Stand-in for scrapling AsyncStealthySession used by browser-backend tests."""

    def __init__(self, responses=None, delay=0.0):
        self.responses = list(responses or [])
        self.delay = delay
        self.start_calls = 0
        self.close_calls = 0
        self.fetch_calls = []
        self.in_flight = 0
        self.max_in_flight = 0

    async def start(self):
        self.start_calls += 1

    async def close(self):
        self.close_calls += 1

    async def fetch(self, url, **kwargs):
        self.fetch_calls.append((url, kwargs))
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            item = self.responses.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        finally:
            self.in_flight -= 1


def _mock_post_response(html, status_code=200):
    """Create a mock httpx.Response for POST requests."""
    resp = MagicMock(spec=httpx.Response)
    resp.text = html
    resp.status_code = status_code
    resp.raise_for_status = MagicMock()
    return resp


class TestDuckDuckGoSearcherParsing(unittest.TestCase):
    def _run_search(self, html, max_results=10, region=""):
        """Helper to run a search with mocked HTTP."""
        searcher = DuckDuckGoSearcher(backend="httpx")
        ctx = DummyCtx()

        mock_resp = _mock_post_response(html)
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client):
            results = asyncio.run(searcher.search("test query", ctx, max_results, region))
        return results

    def test_search_parses_results_from_html(self):
        html = _make_ddg_html([
            {"title": "Result One", "href": "https://one.com", "snippet": "Snippet 1"},
            {"title": "Result Two", "href": "https://two.com", "snippet": "Snippet 2"},
            {"title": "Result Three", "href": "https://three.com", "snippet": "Snippet 3"},
        ])
        results = self._run_search(html)
        self.assertEqual(len(results), 3)
        self.assertEqual(results[0].title, "Result One")
        self.assertEqual(results[0].link, "https://one.com")
        self.assertEqual(results[0].snippet, "Snippet 1")
        self.assertEqual(results[1].title, "Result Two")
        self.assertEqual(results[2].title, "Result Three")

    def test_search_cleans_redirect_urls(self):
        encoded_url = "https%3A%2F%2Fexample.com%2Fpage"
        html = _make_ddg_html([
            {
                "title": "Redirected",
                "href": f"//duckduckgo.com/l/?uddg={encoded_url}&rut=abc",
                "snippet": "A snippet",
            },
        ])
        results = self._run_search(html)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].link, "https://example.com/page")

    def test_search_filters_ads(self):
        html = _make_ddg_html([
            {"title": "Ad Result", "href": "https://duckduckgo.com/y.js?ad=1", "snippet": "Ad"},
            {"title": "Real Result", "href": "https://real.com", "snippet": "Real"},
        ])
        results = self._run_search(html)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].title, "Real Result")

    def test_search_respects_max_results(self):
        html = _make_ddg_html([
            {"title": f"R{i}", "href": f"https://r{i}.com", "snippet": f"S{i}"}
            for i in range(5)
        ])
        results = self._run_search(html, max_results=2)
        self.assertEqual(len(results), 2)

    def test_search_handles_missing_snippet(self):
        html = _make_ddg_html([
            {"title": "No Snippet", "href": "https://nosnip.com"},
        ])
        results = self._run_search(html)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].snippet, "")

    def test_search_returns_empty_on_timeout(self):
        searcher = DuckDuckGoSearcher(backend="httpx")
        ctx = DummyCtx()

        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=httpx.TimeoutException("timeout"))
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client):
            results = asyncio.run(searcher.search("test", ctx))
        self.assertEqual(results, [])

    def test_search_returns_empty_on_http_error(self):
        searcher = DuckDuckGoSearcher(backend="httpx")
        ctx = DummyCtx()

        mock_resp = MagicMock()
        mock_resp.status_code = 503
        mock_resp.request = MagicMock()
        error = httpx.HTTPStatusError("error", request=mock_resp.request, response=mock_resp)

        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=mock_resp)
        mock_resp.raise_for_status = MagicMock(side_effect=error)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client):
            results = asyncio.run(searcher.search("test", ctx))
        self.assertEqual(results, [])

    def test_search_returns_empty_on_no_results(self):
        html = "<html><body><p>No results</p></body></html>"
        results = self._run_search(html)
        self.assertEqual(results, [])


class TestPhraseOperatorRetry(unittest.TestCase):
    """html.duckduckgo.com has no phrase operator; a quoted query must not read as "blocked".

    Measured against the live endpoint: the same words with quotes return a 6.7 KB
    "No results found" page, and without quotes return 10 results. The server used to
    report both as "Successfully found 0 results".
    """

    def _run_two_page_search(self, first_html, second_html, query):
        """Run one search whose first response is `first_html` and second is `second_html`."""
        searcher = DuckDuckGoSearcher(backend="httpx")
        ctx = RecordingCtx()
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(
            side_effect=[_mock_post_response(first_html), _mock_post_response(second_html)]
        )
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)
        with patch("httpx.AsyncClient", return_value=mock_client):
            results = asyncio.run(searcher.search(query, ctx))
        sent = [c.kwargs["data"]["q"] for c in mock_client.post.call_args_list]
        return results, sent, ctx

    def test_quoted_no_match_query_is_retried_without_quotes(self):
        query = 'Harman PPR headphone "114.49" "12.62" absolute slope'
        recovered = _make_ddg_html(
            [{"title": "Headphone Test Lab", "href": "https://lab.example/x", "snippet": "PPR"}]
        )
        results, sent, ctx = self._run_two_page_search(
            _make_no_results_html(query), recovered, query
        )
        self.assertEqual(len(sent), 2, "a recoverable no-match page must be retried once")
        self.assertEqual(sent[0], query, "the query as the caller wrote it goes out first")
        self.assertNotIn('"', sent[1], f"retry must drop the phrase quotes: {sent[1]}")
        self.assertIn("114.49", sent[1], "retry must keep the words")
        self.assertEqual([r.title for r in results], ["Headphone Test Lab"])
        self.assertTrue(
            any("phrase operator" in m for m in ctx.infos),
            f"the retry must be explained to the client: {ctx.infos}",
        )

    def test_unquoted_no_match_query_is_not_retried(self):
        query = "zzqxvjkwlmmztbq nonsense token"
        results, sent, _ = self._run_two_page_search(
            _make_no_results_html(query),
            _make_ddg_html([{"title": "X", "href": "https://x.example", "snippet": "s"}]),
            query,
        )
        self.assertEqual(len(sent), 1, "nothing recoverable about a quote-free zero")
        self.assertEqual(results, [])

    def test_results_page_does_not_trigger_a_second_request(self):
        page = _make_ddg_html(
            [{"title": "Only", "href": "https://only.example", "snippet": "s"}]
        )
        results, sent, _ = self._run_two_page_search(page, page, 'quoted "phrase" query')
        self.assertEqual(len(sent), 1)
        self.assertEqual(len(results), 1)

    def test_zero_results_page_detection(self):
        self.assertTrue(_zero_results_page(_make_no_results_html("some \"query\"")))
        self.assertFalse(_zero_results_page(_make_ddg_html([{"title": "a", "href": "https://a.example"}])))
        self.assertFalse(_zero_results_page(""))

    def test_dequote_keeps_words_and_never_fuses_them(self):
        self.assertEqual(_dequote_query('a "b c" d'), "a b c d")
        self.assertEqual(_dequote_query('a"b'), "a b", "quotes become spaces, not nothing")
        self.assertEqual(_dequote_query("\u201cquoted\u201d terms"), "quoted terms")
        self.assertEqual(_dequote_query("no  quotes   here"), "no quotes here")
        self.assertEqual(_dequote_query(_dequote_query('x "y"')), "x y", "idempotent")

    def test_phrase_quoted_covers_straight_and_curly_quotes(self):
        self.assertTrue(_phrase_quoted('say "hi"'))
        self.assertTrue(_phrase_quoted("say \u201chi\u201d"))
        self.assertFalse(_phrase_quoted("say hi"))
        self.assertFalse(_phrase_quoted("apostrophe's don't count"))

    def test_serp_text_does_not_fuse_words_across_highlights(self):
        # This is the shape the live endpoint sends: text split at every matched term.
        node = BeautifulSoup(
            "<div class='result__snippet'>the <b>preference</b> rating <b>falls</b>"
            "&nbsp;sharply</div>",
            "html.parser",
        ).select_one(".result__snippet")
        fused = node.get_text(strip=True)
        self.assertIn("thepreferencerating", fused, "the old behaviour, kept honest")
        self.assertEqual(_serp_text(node), "the preference rating falls sharply")

    def test_parse_search_results_survives_a_no_results_page(self):
        page = _make_no_results_html('"q"')
        self.assertEqual(_parse_search_results(page, 10), [])

    def test_outcome_logging_names_the_failure_mode(self):
        async def check(html):
            ctx = RecordingCtx()
            await _log_search_outcome(html, [], ctx)
            return ctx

        empty = asyncio.run(check("   "))
        self.assertTrue(empty.errors, "an empty body is an error, not a quiet zero")

        no_match = asyncio.run(check(_make_no_results_html("q")))
        self.assertTrue(
            any("no matches" in m for m in no_match.infos) and not no_match.errors,
            f"a genuine no-match page is not an error: {no_match.infos}{no_match.errors}",
        )

        drifted = asyncio.run(check("<html><body><section>totally new markup</section></body></html>"))
        self.assertTrue(
            any("markup" in m for m in drifted.errors),
            f"SERP drift must be reported loudly: {drifted.errors}",
        )


class TestDuckDuckGoSearcherBackend(unittest.TestCase):
    def test_is_search_block_truth_table(self):
        # 202 (fingerprint block) and 403 are block signals regardless of body.
        self.assertTrue(_is_search_block(202, "<html>14kb block page</html>"))
        self.assertTrue(_is_search_block(403, "forbidden"))
        # A truly empty 200 body is a block; a 200 with any content is not.
        self.assertTrue(_is_search_block(200, "   "))
        self.assertFalse(_is_search_block(200, "<html>real results</html>"))
        # Non-2xx errors are handled via raise_for_status, not this helper.
        self.assertFalse(_is_search_block(500, ""))

    def test_default_backend_is_browser(self):
        self.assertEqual(DuckDuckGoSearcher().backend, "browser")

    def test_valid_backends_accepted(self):
        for backend in ("httpx", "curl", "auto", "browser"):
            with self.subTest(backend=backend):
                self.assertEqual(DuckDuckGoSearcher(backend=backend).backend, backend)

    def test_init_rejects_unknown_backend(self):
        with self.assertRaises(ValueError):
            DuckDuckGoSearcher(backend="bogus")

    def test_auto_falls_back_to_curl_on_202(self):
        """A 202 fingerprint-block on httpx must transparently retry with curl."""
        searcher = DuckDuckGoSearcher(backend="auto")
        html = _make_ddg_html([
            {"title": "Rescued", "href": "https://rescued.com", "snippet": "via curl"},
        ])
        called = {"curl": 0}

        async def fake_httpx(data):
            return 202, "<html><body>empty block page</body></html>"

        async def fake_curl(data):
            called["curl"] += 1
            return html

        with patch.object(searcher, "_request_httpx", side_effect=fake_httpx), \
             patch.object(searcher, "_request_curl", side_effect=fake_curl):
            results = asyncio.run(searcher.search("q", DummyCtx()))

        self.assertEqual(called["curl"], 1)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].title, "Rescued")

    def test_auto_falls_back_to_curl_on_403(self):
        searcher = DuckDuckGoSearcher(backend="auto")
        html = _make_ddg_html([
            {"title": "Rescued", "href": "https://rescued.com", "snippet": "via curl"},
        ])
        mock_resp = MagicMock()
        mock_resp.status_code = 403
        err = httpx.HTTPStatusError("forbidden", request=MagicMock(), response=mock_resp)
        called = {"curl": 0}

        async def fake_httpx(data):
            raise err

        async def fake_curl(data):
            called["curl"] += 1
            return html

        with patch.object(searcher, "_request_httpx", side_effect=fake_httpx), \
             patch.object(searcher, "_request_curl", side_effect=fake_curl):
            results = asyncio.run(searcher.search("q", DummyCtx()))

        self.assertEqual(called["curl"], 1)
        self.assertEqual(len(results), 1)

    def test_auto_does_not_fall_back_on_normal_results(self):
        searcher = DuckDuckGoSearcher(backend="auto")
        html = _make_ddg_html([
            {"title": "Normal", "href": "https://normal.com", "snippet": "ok"},
        ])
        called = {"curl": 0}

        async def fake_httpx(data):
            return 200, html

        async def fake_curl(data):
            called["curl"] += 1
            return "<html></html>"

        with patch.object(searcher, "_request_httpx", side_effect=fake_httpx), \
             patch.object(searcher, "_request_curl", side_effect=fake_curl):
            results = asyncio.run(searcher.search("q", DummyCtx()))

        self.assertEqual(called["curl"], 0)
        self.assertEqual(len(results), 1)

    def test_auto_falls_back_to_curl_on_connect_error(self):
        """A rejected TLS handshake (httpx.ConnectError) should retry with curl."""
        searcher = DuckDuckGoSearcher(backend="auto")
        html = _make_ddg_html([
            {"title": "Rescued", "href": "https://rescued.com", "snippet": "via curl"},
        ])
        called = {"curl": 0}

        async def fake_httpx(data):
            raise httpx.ConnectError("TLS handshake rejected")

        async def fake_curl(data):
            called["curl"] += 1
            return html

        with patch.object(searcher, "_request_httpx", side_effect=fake_httpx), \
             patch.object(searcher, "_request_curl", side_effect=fake_curl):
            results = asyncio.run(searcher.search("q", DummyCtx()))

        self.assertEqual(called["curl"], 1)
        self.assertEqual(len(results), 1)

    def test_empty_results_message_omits_hint_when_curl_installed(self):
        """When curl_cffi is available the 'install [browser]' hint is dropped."""
        searcher = DuckDuckGoSearcher()
        with patch("duckduckgo_mcp_server.server._curl_cffi_available", return_value=True):
            message = searcher.format_results_for_llm([])
        self.assertIn("No results were found", message)
        self.assertNotIn("pip install", message)

    def test_empty_results_message_includes_hint_when_curl_missing(self):
        searcher = DuckDuckGoSearcher()
        with patch("duckduckgo_mcp_server.server._curl_cffi_available", return_value=False):
            message = searcher.format_results_for_llm([])
        self.assertIn("pip install 'duckduckgo-mcp-server-stealth[curl]'", message)

    def test_httpx_backend_does_not_fall_back_on_202(self):
        """Explicit httpx backend keeps legacy behavior: 202 → 0 results, no curl."""
        searcher = DuckDuckGoSearcher(backend="httpx")
        called = {"curl": 0}

        async def fake_httpx(data):
            return 202, "<html><body>empty block page</body></html>"

        async def fake_curl(data):
            called["curl"] += 1
            return "should not be called"

        with patch.object(searcher, "_request_httpx", side_effect=fake_httpx), \
             patch.object(searcher, "_request_curl", side_effect=fake_curl):
            results = asyncio.run(searcher.search("q", DummyCtx()))

        self.assertEqual(called["curl"], 0)
        self.assertEqual(results, [])

    def test_curl_backend_missing_dependency_returns_empty(self):
        """curl backend with curl_cffi absent → empty results (hint logged), no crash."""
        searcher = DuckDuckGoSearcher(backend="curl")
        with patch.dict(sys.modules, {"curl_cffi": None, "curl_cffi.requests": None}):
            results = asyncio.run(searcher.search("q", DummyCtx()))
        self.assertEqual(results, [])

    def test_browser_backend_uses_persistent_headless_spa(self):
        """Browser backend drives the persistent headless duckduckgo.com SPA."""
        searcher = DuckDuckGoSearcher(backend="browser")
        html = _make_spa_ddg_html([
            {"title": "Browser Result", "href": "https://browser.example.com", "snippet": "Browser snippet"},
        ])
        session = FakeBrowserSession([_spa_response(html)])

        with patch.object(searcher, "_make_browser_session", return_value=session):
            results = asyncio.run(searcher.search("test query", DummyCtx(), region="us-en"))

        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].title, "Browser Result")
        self.assertEqual(results[0].link, "https://browser.example.com")
        self.assertEqual(results[0].snippet, "Browser snippet")
        self.assertEqual(session.start_calls, 1)

        url, kwargs = session.fetch_calls[0]
        self.assertIn("duckduckgo.com/?", url)
        self.assertIn("test+query", url)
        self.assertIn("kl=us-en", url)
        self.assertIn("kp=-1", url)
        self.assertIn("ia=web", url)
        self.assertNotIn("html.duckduckgo.com", url)
        self.assertIn("page_action", kwargs)

    def test_browser_session_launch_options(self):
        """Session is headless, persistent, single-attempt, muted, with spoof setup."""
        with tempfile.TemporaryDirectory() as profile:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=profile,
                browser_timeout_ms=12345,
                browser_query_gap_ms=0,
            )
            fake = MagicMock()
            with patch(
                "scrapling.engines._browsers._stealth.AsyncStealthySession",
                return_value=fake,
            ) as ctor:
                session = searcher._make_browser_session()

        self.assertIs(session, fake)
        kwargs = ctor.call_args.kwargs
        self.assertTrue(kwargs["headless"])
        self.assertEqual(kwargs["user_data_dir"], profile)
        self.assertFalse(kwargs["google_search"])
        self.assertEqual(kwargs["timeout"], 12345)
        self.assertEqual(kwargs["retries"], 1)
        self.assertEqual(kwargs["extra_flags"], ["--mute-audio"])
        self.assertIs(kwargs.get("page_setup"), _browser_page_setup)
        self.assertNotIn("useragent", kwargs)
        self.assertNotIn("extra_headers", kwargs)

    def test_browser_session_headful_override(self):
        """DDG_BROWSER_HEADLESS=false keeps the headful path without the headless spoof."""
        with tempfile.TemporaryDirectory() as profile:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=profile,
                browser_headless=False,
            )
            with patch(
                "scrapling.engines._browsers._stealth.AsyncStealthySession",
                return_value=MagicMock(),
            ) as ctor:
                searcher._make_browser_session()

        kwargs = ctor.call_args.kwargs
        self.assertFalse(kwargs["headless"])
        self.assertNotIn("page_setup", kwargs)

    def test_browser_page_setup_installs_spoof_script(self):
        """The headless page setup masks the WebGL renderer before navigation."""
        page = MagicMock()
        page.add_init_script = AsyncMock()
        asyncio.run(_browser_page_setup(page))
        page.add_init_script.assert_awaited_once()
        script = page.add_init_script.call_args.kwargs.get("script", "")
        self.assertIn("WebGLRenderingContext", script)
        self.assertIn("37445", script)
        self.assertIn("37446", script)

        # A browser build rejecting the hook must not abort the search.
        page.add_init_script = AsyncMock(side_effect=RuntimeError("unsupported"))
        asyncio.run(_browser_page_setup(page))

    def test_browser_backend_challenge_raises_and_cools_down(self):
        """A DDG anomaly page is an explicit error and trips the cooldown."""
        searcher = DuckDuckGoSearcher(
            backend="browser", challenge_cooldown_base=60, challenge_cooldown_max=120
        )
        session = FakeBrowserSession([
            _spa_response(_load_fixture("ddg_spa_challenge.html"), status=200),
        ])

        async def run():
            with patch.object(searcher, "_make_browser_session", return_value=session):
                with self.assertRaises(SearchChallengeError) as first:
                    await searcher.search("test query", DummyCtx())
                self.assertIn("cooling down", str(first.exception))
                self.assertNotIn("No results were found", str(first.exception))
                self.assertEqual(len(session.fetch_calls), 1)

                # Second attempt while cooling down must not touch the browser.
                with self.assertRaises(SearchChallengeError) as second:
                    await searcher.search("another query", DummyCtx())
                self.assertIn("cooling down", str(second.exception))
                self.assertEqual(len(session.fetch_calls), 1)

        asyncio.run(run())

    def test_browser_backend_blocked_status_raises_challenge(self):
        """HTTP 202 from the browser backend is a challenge, not empty results."""
        searcher = DuckDuckGoSearcher(backend="browser")
        session = FakeBrowserSession([
            _spa_response("<html><body>anomaly</body></html>", status=202),
        ])
        with patch.object(searcher, "_make_browser_session", return_value=session):
            with self.assertRaises(SearchChallengeError):
                asyncio.run(searcher.search("test query", DummyCtx()))

    def test_browser_backend_blocked_body_raises_challenge(self):
        """A body-level block page from the browser backend is a challenge."""
        searcher = DuckDuckGoSearcher(backend="browser")
        session = FakeBrowserSession([
            _spa_response("<html><body>Sorry... your search was blocked</body></html>", status=200),
        ])
        with patch.object(searcher, "_make_browser_session", return_value=session):
            with self.assertRaises(SearchChallengeError):
                asyncio.run(searcher.search("test query", DummyCtx()))

    def test_challenge_backoff_doubles_caps_and_resets_on_success(self):
        searcher = DuckDuckGoSearcher(
            backend="browser",
            challenge_cooldown_base=10.0,
            challenge_cooldown_max=30.0,
            browser_query_gap_ms=0,
        )
        success_html = _make_spa_ddg_html([
            {"title": "Recovered", "href": "https://recovered.example", "snippet": "ok"},
        ])
        challenge_html = _load_fixture("ddg_spa_challenge.html")
        session = FakeBrowserSession([
            _spa_response(challenge_html, status=200),
            _spa_response(challenge_html, status=200),
            _spa_response(challenge_html, status=200),
            _spa_response(success_html, status=200),
        ])

        async def run():
            with patch.object(searcher, "_make_browser_session", return_value=session):
                for expected_strikes, expected_cooldown in ((1, 10), (2, 20), (3, 30)):
                    searcher._challenge_until = 0.0
                    with self.assertRaises(SearchChallengeError):
                        await searcher.search("challenge", DummyCtx())
                    self.assertEqual(searcher._challenge_strikes, expected_strikes)
                    remaining = searcher._challenge_retry_after()
                    self.assertGreater(remaining, expected_cooldown - 2.0)
                    self.assertLessEqual(remaining, expected_cooldown + 0.5)

                searcher._challenge_until = 0.0
                results = await searcher.search("success", DummyCtx())
                self.assertEqual(results[0].title, "Recovered")
                self.assertEqual(searcher._challenge_strikes, 0)
                self.assertEqual(searcher._challenge_until, 0.0)

        asyncio.run(run())

    def test_browser_backend_reuses_session_and_serializes(self):
        searcher = DuckDuckGoSearcher(backend="browser", browser_query_gap_ms=0)
        html = _make_spa_ddg_html([
            {"title": "Shared", "href": "https://shared.example", "snippet": "s"},
        ])
        session = FakeBrowserSession(
            [_spa_response(html), _spa_response(html)], delay=0.05
        )

        async def run():
            with patch.object(searcher, "_make_browser_session", return_value=session):
                first, second = await asyncio.gather(
                    searcher.search("one", DummyCtx()),
                    searcher.search("two", DummyCtx()),
                )
            await searcher.aclose()
            return first, second

        first, second = asyncio.run(run())
        self.assertEqual(len(first), 1)
        self.assertEqual(len(second), 1)
        self.assertEqual(session.start_calls, 1)
        self.assertEqual(len(session.fetch_calls), 2)
        self.assertEqual(session.max_in_flight, 1)

    def test_browser_session_closes_after_idle_timeout(self):
        """An unused browser session is closed after the idle timeout."""
        searcher = DuckDuckGoSearcher(
            backend="browser", browser_query_gap_ms=0, browser_idle_timeout_s=0.15
        )
        html = _make_spa_ddg_html([
            {"title": "Idle", "href": "https://idle.example", "snippet": "s"},
        ])
        session = FakeBrowserSession([_spa_response(html)])

        async def run():
            with patch.object(searcher, "_make_browser_session", return_value=session):
                results = await searcher.search("idle query", DummyCtx())
            self.assertEqual(len(results), 1)
            self.assertEqual(session.close_calls, 0)
            deadline = time.monotonic() + 2.0
            while session.close_calls == 0 and time.monotonic() < deadline:
                await asyncio.sleep(0.02)

        asyncio.run(run())
        self.assertEqual(session.close_calls, 1)
        self.assertIsNone(searcher._browser_session)
        self.assertIsNone(searcher._browser_idle_task)

    def test_new_search_cancels_pending_idle_close(self):
        """A new search cancels the previous idle timer and keeps one session."""
        searcher = DuckDuckGoSearcher(
            backend="browser", browser_query_gap_ms=0, browser_idle_timeout_s=10.0
        )
        html = _make_spa_ddg_html([
            {"title": "Busy", "href": "https://busy.example", "snippet": "s"},
        ])
        session = FakeBrowserSession([_spa_response(html), _spa_response(html)])

        async def run():
            with patch.object(searcher, "_make_browser_session", return_value=session):
                await searcher.search("one", DummyCtx())
                first_timer = searcher._browser_idle_task
                self.assertIsNotNone(first_timer)
                await searcher.search("two", DummyCtx())
                self.assertIsNot(first_timer, searcher._browser_idle_task)
                await asyncio.sleep(0)
                self.assertTrue(first_timer.done())
                self.assertTrue(first_timer.cancelled())
                self.assertEqual(session.start_calls, 1)
                self.assertEqual(session.close_calls, 0)
                await searcher.aclose()

        asyncio.run(run())
        self.assertEqual(session.close_calls, 1)
        self.assertIsNone(searcher._browser_idle_task)

    def test_browser_backend_falls_back_to_homepage_on_soft_miss(self):
        searcher = DuckDuckGoSearcher(backend="browser", browser_query_gap_ms=0)
        success_html = _make_spa_ddg_html([
            {"title": "From Homepage", "href": "https://home.example", "snippet": "ok"},
        ])
        session = FakeBrowserSession([
            _spa_response("<html><body>still loading</body></html>", status=200),
            _spa_response(success_html, status=200),
        ])

        with patch.object(searcher, "_make_browser_session", return_value=session):
            results = asyncio.run(searcher.search("test query", DummyCtx()))

        self.assertEqual(len(results), 1)
        self.assertEqual(len(session.fetch_calls), 2)
        self.assertIn("duckduckgo.com/?", session.fetch_calls[0][0])
        self.assertTrue(session.fetch_calls[1][0].startswith("https://duckduckgo.com/"))

    def test_browser_backend_launch_failure_is_actionable(self):
        searcher = DuckDuckGoSearcher(backend="browser", browser_auto_install=False)
        session = FakeBrowserSession()
        session.start = AsyncMock(
            side_effect=RuntimeError(
                "Executable doesn't exist at /cache/chromium-1248/chrome-linux64/chrome"
            )
        )
        session.close = AsyncMock()

        with patch.object(searcher, "_make_browser_session", return_value=session):
            with self.assertRaises(SearchBackendError) as ctx:
                asyncio.run(searcher.search("test query", DummyCtx()))

        message = str(ctx.exception)
        self.assertIn("Executable doesn't exist", message)
        self.assertIn("-m patchright install chromium --no-shell", message)
        self.assertIn("PLAYWRIGHT_BROWSERS_PATH=", message)
        self.assertIn("PLAYWRIGHT_SKIP_BROWSER_GC=1", message)
        session.close.assert_awaited()

    def test_browser_backend_missing_scrapling_raises_backend_error(self):
        """Browser backend with scrapling absent surfaces an error, not no-results."""
        searcher = DuckDuckGoSearcher(backend="browser")
        with patch.dict(
            sys.modules,
            {
                "scrapling": None,
                "scrapling.engines": None,
                "scrapling.engines._browsers": None,
                "scrapling.engines._browsers._stealth": None,
            },
        ):
            with self.assertRaises(SearchBackendError):
                asyncio.run(searcher.search("test query", DummyCtx()))

    def test_aclose_closes_browser_session(self):
        searcher = DuckDuckGoSearcher(backend="browser")
        html = _make_spa_ddg_html([
            {"title": "Close Me", "href": "https://close.example", "snippet": "s"},
        ])
        session = FakeBrowserSession([_spa_response(html)])

        async def run():
            with patch.object(searcher, "_make_browser_session", return_value=session):
                await searcher.search("test query", DummyCtx())
            await searcher.aclose()

        asyncio.run(run())
        self.assertEqual(session.close_calls, 1)
        self.assertIsNone(searcher._browser_session)
        self.assertIsNone(searcher._browser_idle_task)


class TestPersistentBrowserLifecycle(unittest.TestCase):
    """Persistent browser dir, executable_path wiring, auto-healing, and lock recovery."""

    def test_default_browser_data_dir_uses_xdg_data_not_cache(self):
        with tempfile.TemporaryDirectory() as xdg_data:
            with patch.dict(os.environ, {"XDG_DATA_HOME": xdg_data}, clear=False), \
                 patch.object(sys, "platform", "linux"):
                path = _default_browser_data_dir()
        self.assertEqual(
            path, os.path.join(xdg_data, "duckduckgo-mcp-server", "browsers")
        )
        self.assertNotIn("ms-playwright", path)
        self.assertNotIn(".cache", path)

    def test_resolve_browsers_path_precedence(self):
        with tempfile.TemporaryDirectory() as td:
            ddg_dir = os.path.join(td, "ddg-browsers")
            pw_dir = os.path.join(td, "pw-browsers")
            xdg_data = os.path.join(td, "xdg-data")
            with patch.dict(
                os.environ,
                {"PLAYWRIGHT_BROWSERS_PATH": pw_dir, "XDG_DATA_HOME": xdg_data},
                clear=False,
            ), patch.object(sys, "platform", "linux"):
                self.assertEqual(_resolve_browsers_path(ddg_dir), os.path.abspath(ddg_dir))
                self.assertEqual(_resolve_browsers_path(""), os.path.abspath(pw_dir))
                self.assertEqual(_resolve_browsers_path("0"), "0")

            env_without_pw = {
                k: v for k, v in os.environ.items() if k != "PLAYWRIGHT_BROWSERS_PATH"
            }
            env_without_pw["XDG_DATA_HOME"] = xdg_data
            with patch.dict(os.environ, env_without_pw, clear=True), \
                 patch.object(sys, "platform", "linux"):
                self.assertEqual(
                    _resolve_browsers_path(""),
                    os.path.abspath(
                        os.path.join(xdg_data, "duckduckgo-mcp-server", "browsers")
                    ),
                )

    def test_is_patchright_chromium_installed_requires_marker_and_executable(self):
        fake_spec = {
            "revision": "1248",
            "browser_version": "156.0.8078.4",
            "package_dir": "/fake/patchright/driver/package",
        }
        with tempfile.TemporaryDirectory() as browsers_root:
            with patch(
                "duckduckgo_mcp_server.server._patchright_chromium_spec",
                return_value=fake_spec,
            ), patch.object(sys, "platform", "linux"), \
               patch("duckduckgo_mcp_server.server.platform.machine", return_value="x86_64"):
                installed, browser_dir, rev = _is_patchright_chromium_installed(browsers_root)
                self.assertFalse(installed)
                self.assertEqual(rev, "1248")
                expected_dir = os.path.join(browsers_root, "chromium-1248")
                self.assertEqual(browser_dir, expected_dir)
                assert browser_dir is not None

                exe_path = os.path.join(browser_dir, "chrome-linux64", "chrome")
                os.makedirs(os.path.dirname(exe_path), exist_ok=True)
                with open(exe_path, "wb") as fh:
                    fh.write(b"#!/bin/sh\n")
                os.chmod(exe_path, 0o700)
                # Executable alone without INSTALLATION_COMPLETE is treated as incomplete.
                self.assertFalse(_is_patchright_chromium_installed(browsers_root)[0])

                marker_path = os.path.join(browser_dir, "INSTALLATION_COMPLETE")
                with open(marker_path, "w", encoding="utf-8") as fh:
                    fh.write("")
                self.assertTrue(_is_patchright_chromium_installed(browsers_root)[0])

                # Non-executable binary is rejected on POSIX.
                os.chmod(exe_path, 0o644)
                self.assertFalse(_is_patchright_chromium_installed(browsers_root)[0])

    def test_browser_session_start_scopes_playwright_browsers_path_and_skip_gc(self):
        with tempfile.TemporaryDirectory() as td:
            browsers_dir = os.path.join(td, "persistent-browsers")
            profile_dir = os.path.join(td, "profile")
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=profile_dir,
                browser_data_dir=browsers_dir,
                browser_query_gap_ms=0,
            )
            seen_env = {}
            html = _make_spa_ddg_html([
                {"title": "OK", "href": "https://ok.example", "snippet": "s"},
            ])
            session = FakeBrowserSession([_spa_response(html)])

            async def recording_start():
                seen_env["PLAYWRIGHT_BROWSERS_PATH"] = os.environ.get("PLAYWRIGHT_BROWSERS_PATH")
                seen_env["PLAYWRIGHT_SKIP_BROWSER_GC"] = os.environ.get("PLAYWRIGHT_SKIP_BROWSER_GC")
                session.start_calls += 1

            session.start = recording_start
            prior_pw = os.environ.get("PLAYWRIGHT_BROWSERS_PATH")
            prior_gc = os.environ.get("PLAYWRIGHT_SKIP_BROWSER_GC")

            with patch.object(searcher, "_make_browser_session", return_value=session):
                results = asyncio.run(searcher.search("env test", DummyCtx()))

            self.assertEqual(len(results), 1)
            self.assertEqual(seen_env["PLAYWRIGHT_BROWSERS_PATH"], os.path.abspath(browsers_dir))
            self.assertEqual(seen_env["PLAYWRIGHT_SKIP_BROWSER_GC"], "1")
            self.assertEqual(os.environ.get("PLAYWRIGHT_BROWSERS_PATH"), prior_pw)
            self.assertEqual(os.environ.get("PLAYWRIGHT_SKIP_BROWSER_GC"), prior_gc)

    def test_browser_executable_path_wired_via_scrapling_env_and_validated(self):
        with tempfile.TemporaryDirectory() as td:
            profile_dir = os.path.join(td, "profile")
            fake_chrome = os.path.join(td, "fake-chrome")
            with open(fake_chrome, "wb") as fh:
                fh.write(b"#!/bin/sh\n")
            os.chmod(fake_chrome, 0o700)

            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=profile_dir,
                browser_executable_path=fake_chrome,
            )
            seen = {}

            def fake_ctor(**kwargs):
                seen["kwargs"] = kwargs
                seen["env"] = os.environ.get("SCRAPLING_EXECUTABLE_PATH")
                obj = MagicMock()
                obj._browser_options = {}
                return obj

            prior = os.environ.get("SCRAPLING_EXECUTABLE_PATH")
            with patch(
                "scrapling.engines._browsers._stealth.AsyncStealthySession",
                side_effect=fake_ctor,
            ):
                session = searcher._make_browser_session()

            self.assertNotIn("executable_path", seen["kwargs"])
            self.assertEqual(seen["env"], os.path.abspath(fake_chrome))
            self.assertEqual(session._browser_options["executable_path"], os.path.abspath(fake_chrome))
            self.assertEqual(os.environ.get("SCRAPLING_EXECUTABLE_PATH"), prior)

            # Verify against the real Scrapling AsyncStealthySession class too so
            # we know Scrapling itself keeps executable_path in _browser_options.
            real_session = searcher._make_browser_session()
            self.assertEqual(
                real_session._browser_options.get("executable_path"),
                os.path.abspath(fake_chrome),
            )

            # Missing executable fails fast with a clear SearchBackendError.
            bad_searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=profile_dir,
                browser_executable_path=os.path.join(td, "missing-chrome"),
            )
            with self.assertRaises(SearchBackendError) as ctx:
                bad_searcher._make_browser_session()
            self.assertIn("not found or not executable", str(ctx.exception))

    def test_auto_install_heals_missing_browser_and_retries_once(self):
        with tempfile.TemporaryDirectory() as td:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "profile"),
                browser_data_dir=os.path.join(td, "browsers"),
                browser_query_gap_ms=0,
                browser_auto_install=True,
            )
            broken = FakeBrowserSession()
            broken.start = AsyncMock(
                side_effect=RuntimeError(
                    "Executable doesn't exist at /data/browsers/chromium-1248/chrome-linux64/chrome"
                )
            )
            broken.close = AsyncMock()

            html = _make_spa_ddg_html([
                {"title": "Healed Result", "href": "https://healed.example", "snippet": "ok"},
            ])
            healed = FakeBrowserSession([_spa_response(html)])

            with patch.object(searcher, "_make_browser_session", side_effect=[broken, healed]), \
                 patch.object(searcher, "_run_patchright_install", new=AsyncMock()) as mock_install:
                results = asyncio.run(searcher.search("heal me", DummyCtx()))

            self.assertEqual(len(results), 1)
            self.assertEqual(results[0].title, "Healed Result")
            mock_install.assert_awaited_once_with(force=True)
            broken.close.assert_awaited()
            self.assertEqual(healed.start_calls, 1)

    def test_auto_install_does_not_loop_if_retry_still_missing(self):
        with tempfile.TemporaryDirectory() as td:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "profile"),
                browser_data_dir=os.path.join(td, "browsers"),
                browser_auto_install=True,
            )
            err = RuntimeError("Executable doesn't exist at /data/browsers/chromium-1248/chrome")
            first = FakeBrowserSession()
            first.start = AsyncMock(side_effect=err)
            first.close = AsyncMock()
            second = FakeBrowserSession()
            second.start = AsyncMock(side_effect=err)
            second.close = AsyncMock()

            with patch.object(searcher, "_make_browser_session", side_effect=[first, second]), \
                 patch.object(searcher, "_run_patchright_install", new=AsyncMock()) as mock_install:
                with self.assertRaises(SearchBackendError):
                    asyncio.run(searcher.search("still broken", DummyCtx()))

            mock_install.assert_awaited_once_with(force=True)
            self.assertEqual(first.close.await_count, 1)
            self.assertEqual(second.close.await_count, 1)

    def test_run_patchright_install_args_env_and_failure_cooldown(self):
        with tempfile.TemporaryDirectory() as td:
            browsers_dir = os.path.join(td, "browsers")
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_data_dir=browsers_dir,
                browser_install_cooldown_s=120.0,
            )

            ok_proc = MagicMock()
            ok_proc.returncode = 0
            ok_proc.communicate = AsyncMock(return_value=(b"ok", b""))
            exp_dir = os.path.join(browsers_dir, "chromium-1248")

            with patch(
                "asyncio.create_subprocess_exec", new=AsyncMock(return_value=ok_proc)
            ) as mock_exec, patch(
                "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                side_effect=[(False, exp_dir, "1248"), (True, exp_dir, "1248")],
            ):
                ran = asyncio.run(searcher.ensure_browser_installed(force=False))

            self.assertTrue(ran)
            args = mock_exec.call_args.args
            kwargs = mock_exec.call_args.kwargs
            self.assertIn("install", args)
            self.assertIn("chromium", args)
            self.assertIn("--no-shell", args)
            self.assertNotIn("--no-remove", args)
            self.assertNotIn("--no-progress", args)
            if sys.platform != "win32":
                self.assertTrue(kwargs.get("start_new_session"))
            self.assertEqual(kwargs["stdin"], asyncio.subprocess.DEVNULL)
            self.assertEqual(kwargs["stdout"], asyncio.subprocess.PIPE)
            self.assertEqual(kwargs["stderr"], asyncio.subprocess.PIPE)
            self.assertEqual(kwargs["env"]["PLAYWRIGHT_BROWSERS_PATH"], os.path.abspath(browsers_dir))
            self.assertEqual(kwargs["env"]["PLAYWRIGHT_SKIP_BROWSER_GC"], "1")
            self.assertEqual(kwargs["env"]["PLAYWRIGHT_DOWNLOAD_NO_PROGRESS"], "1")

            # A failed install surfaces stderr and arms the failure cooldown.
            fail_proc = MagicMock()
            fail_proc.returncode = 1
            fail_proc.communicate = AsyncMock(return_value=(b"", b"network unreachable"))
            with patch(
                "asyncio.create_subprocess_exec", new=AsyncMock(return_value=fail_proc)
            ) as mock_fail_exec:
                with self.assertRaises(SearchBackendError) as first_err:
                    asyncio.run(searcher.ensure_browser_installed(force=True))
                self.assertIn("network unreachable", str(first_err.exception))
                self.assertEqual(mock_fail_exec.await_count, 1)

                # Immediate second call must fail fast on cooldown without spawning again.
                with self.assertRaises(SearchBackendError) as cooldown_err:
                    asyncio.run(searcher.ensure_browser_installed(force=True))
                self.assertIn("recently failed", str(cooldown_err.exception))
                self.assertEqual(mock_fail_exec.await_count, 1)

    def test_cleanup_stale_profile_locks(self):
        if sys.platform == "win32":
            self.skipTest("Chromium SingletonLock symlinks are POSIX-only")
        import socket as _socket

        with tempfile.TemporaryDirectory() as profile_dir:
            lock = os.path.join(profile_dir, "SingletonLock")
            sock = os.path.join(profile_dir, "SingletonSocket")
            cookie = os.path.join(profile_dir, "SingletonCookie")

            # 1. Dead PID -> stale -> removed.
            os.symlink(f"{_socket.gethostname()}-99999999", lock)
            os.symlink("/tmp/dead-socket", sock)
            os.symlink("1234567890", cookie)
            self.assertTrue(_cleanup_stale_profile_locks(profile_dir))
            self.assertFalse(os.path.lexists(lock))
            self.assertFalse(os.path.lexists(sock))
            self.assertFalse(os.path.lexists(cookie))

            # 2. Different host -> stale -> removed.
            os.symlink("other-host-1", lock)
            self.assertTrue(_cleanup_stale_profile_locks(profile_dir))
            self.assertFalse(os.path.lexists(lock))

            # 3. Live PID that belongs to an active Chromium on this profile -> kept.
            os.symlink(f"{_socket.gethostname()}-{os.getpid()}", lock)
            with patch(
                "duckduckgo_mcp_server.server._is_pid_running_chromium_for_profile",
                return_value=True,
            ):
                self.assertFalse(_cleanup_stale_profile_locks(profile_dir))
            self.assertTrue(os.path.lexists(lock))

            # 4. Recycled PID (current python process does NOT use profile_dir) -> stale on Linux.
            if os.path.isdir("/proc"):
                self.assertTrue(_cleanup_stale_profile_locks(profile_dir))
                self.assertFalse(os.path.lexists(lock))

    def test_background_browser_ensure_and_aclose_cancels_inflight_install(self):
        with tempfile.TemporaryDirectory() as td:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_data_dir=os.path.join(td, "browsers"),
                browser_auto_install=True,
            )

            async def run():
                # Already installed -> no background task spawned.
                with patch(
                    "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                    return_value=(True, os.path.join(td, "browsers", "chromium-1248"), "1248"),
                ):
                    self.assertIsNone(searcher.start_background_browser_ensure())

                # Missing -> background task runs and aclose() cancels it cleanly.
                started = asyncio.Event()
                cancelled = {"hit": False}

                async def slow_install(*, force=False):
                    started.set()
                    try:
                        await asyncio.sleep(60)
                    except asyncio.CancelledError:
                        cancelled["hit"] = True
                        raise

                with patch(
                    "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                    return_value=(False, os.path.join(td, "browsers", "chromium-1248"), "1248"),
                ), patch.object(searcher, "_run_patchright_install", side_effect=slow_install):
                    task = searcher.start_background_browser_ensure()
                    self.assertIsNotNone(task)
                    await asyncio.wait_for(started.wait(), timeout=2.0)
                    await asyncio.wait_for(searcher.aclose(), timeout=1.0)
                    self.assertTrue(cancelled["hit"])
                    self.assertIsNone(searcher._browser_install_task)

            asyncio.run(run())

    def test_missing_browser_signal_and_manual_command_helpers(self):
        self.assertTrue(_is_missing_browser_error(RuntimeError("Executable doesn't exist at /x")))
        self.assertTrue(_is_missing_browser_error(RuntimeError("Please run patchright install")))
        self.assertFalse(_is_missing_browser_error(RuntimeError("Connection reset by peer")))
        cmd = _manual_browser_install_command("/data/ddg browsers")
        self.assertIn("PLAYWRIGHT_BROWSERS_PATH=", cmd)
        self.assertIn("PLAYWRIGHT_SKIP_BROWSER_GC=1", cmd)
        self.assertIn("-m patchright install chromium --no-shell", cmd)
        self.assertIn(sys.executable, cmd)
        self.assertNotIn("--no-remove", cmd)

    def test_run_patchright_install_timeout_terminates_subprocess(self):
        with tempfile.TemporaryDirectory() as td:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_data_dir=os.path.join(td, "browsers"),
                browser_install_timeout_s=10.0,
            )
            searcher.browser_install_timeout_s = 0.05

            hanging_proc = MagicMock()
            hanging_proc.returncode = None
            hanging_proc.terminate = MagicMock()
            hanging_proc.kill = MagicMock()
            hanging_proc.wait = AsyncMock(return_value=-15)

            async def hang():
                await asyncio.sleep(5)
                return b"", b""

            hanging_proc.communicate = hang

            with patch(
                "asyncio.create_subprocess_exec", new=AsyncMock(return_value=hanging_proc)
            ):
                with self.assertRaises(SearchBackendError) as ctx:
                    asyncio.run(searcher.ensure_browser_installed(force=True))

            self.assertIn("Timed out", str(ctx.exception))
            hanging_proc.terminate.assert_called_once()

    def test_custom_executable_path_skips_auto_install(self):
        with tempfile.TemporaryDirectory() as td:
            fake_chrome = os.path.join(td, "fake-chrome")
            with open(fake_chrome, "wb") as fh:
                fh.write(b"#!/bin/sh\n")
            os.chmod(fake_chrome, 0o700)

            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "profile"),
                browser_executable_path=fake_chrome,
                browser_auto_install=True,
            )
            broken = FakeBrowserSession()
            broken.start = AsyncMock(
                side_effect=RuntimeError("Executable doesn't exist at /gone/chrome")
            )
            broken.close = AsyncMock()

            with patch.object(searcher, "_make_browser_session", return_value=broken), \
                 patch.object(searcher, "_run_patchright_install", new=AsyncMock()) as mock_install:
                with self.assertRaises(SearchBackendError):
                    asyncio.run(searcher.search("custom exe", DummyCtx()))

            mock_install.assert_not_awaited()
            self.assertFalse(asyncio.run(searcher.ensure_browser_installed(force=True)))

    def test_caller_cancellation_does_not_abort_detached_install(self):
        with tempfile.TemporaryDirectory() as td:
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "profile"),
                browser_data_dir=os.path.join(td, "browsers"),
                browser_query_gap_ms=0,
                browser_auto_install=True,
            )
            html = _make_spa_ddg_html([
                {"title": "Ready", "href": "https://ready.example", "snippet": "ok"},
            ])
            session = FakeBrowserSession([_spa_response(html)])

            async def run():
                install_started = asyncio.Event()
                allow_finish = asyncio.Event()
                install_calls = 0
                install_cancelled = False

                async def slow_install(*, force=False):
                    nonlocal install_calls, install_cancelled
                    install_calls += 1
                    install_started.set()
                    try:
                        await allow_finish.wait()
                    except asyncio.CancelledError:
                        install_cancelled = True
                        raise

                exp_dir = os.path.join(td, "browsers", "chromium-1248")
                with patch(
                    "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                    return_value=(False, exp_dir, "1248"),
                ), patch.object(
                    searcher, "_run_patchright_install", side_effect=slow_install
                ), patch.object(
                    searcher, "_make_browser_session", return_value=session
                ):
                    bg_task = searcher.start_background_browser_ensure()
                    self.assertIsNotNone(bg_task)
                    assert bg_task is not None
                    await asyncio.wait_for(install_started.wait(), timeout=2.0)

                    caller1 = asyncio.create_task(searcher.search("q1", DummyCtx()))
                    await asyncio.sleep(0.02)
                    caller1.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await caller1

                    # Caller cancellation must NOT cancel the detached install task.
                    self.assertFalse(bg_task.cancelled())
                    self.assertFalse(install_cancelled)

                    allow_finish.set()
                    await asyncio.wait_for(bg_task, timeout=2.0)

                    # Subsequent search uses the completed install immediately.
                    results = await searcher.search("q2", DummyCtx())
                    self.assertEqual(len(results), 1)
                    self.assertEqual(results[0].title, "Ready")
                    self.assertEqual(install_calls, 1)

            asyncio.run(run())

    def test_ensure_escalates_force_when_marker_exists_and_verifies_post_install(self):
        fake_spec = {
            "revision": "1248",
            "browser_version": "156.0.8078.4",
            "package_dir": "/fake/patchright/driver/package",
        }
        with tempfile.TemporaryDirectory() as td:
            browsers_dir = os.path.join(td, "browsers")
            rev_dir = os.path.join(browsers_dir, "chromium-1248")
            os.makedirs(rev_dir, exist_ok=True)
            # INSTALLATION_COMPLETE present, but chrome binary is missing!
            with open(os.path.join(rev_dir, "INSTALLATION_COMPLETE"), "w", encoding="utf-8") as fh:
                fh.write("")

            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_data_dir=browsers_dir,
            )
            with patch(
                "duckduckgo_mcp_server.server._patchright_chromium_spec",
                return_value=fake_spec,
            ), patch.object(
                searcher, "_run_patchright_install", new=AsyncMock()
            ) as mock_run:
                ran = asyncio.run(searcher.ensure_browser_installed(force=False))

            self.assertTrue(ran)
            mock_run.assert_awaited_once_with(force=True)

            # Subprocess exits 0 without creating chrome -> must fail verification.
            ok_proc = MagicMock()
            ok_proc.returncode = 0
            ok_proc.communicate = AsyncMock(return_value=(b"", b""))
            with patch(
                "duckduckgo_mcp_server.server._patchright_chromium_spec",
                return_value=fake_spec,
            ), patch(
                "asyncio.create_subprocess_exec", new=AsyncMock(return_value=ok_proc)
            ):
                with self.assertRaises(SearchBackendError) as ctx:
                    asyncio.run(searcher.ensure_browser_installed(force=True))
            self.assertIn("still missing or incomplete", str(ctx.exception))

    def test_terminate_subprocess_uses_process_group_sigkill_fallback_and_cancel(self):
        if sys.platform == "win32":
            self.skipTest("POSIX process groups only")
        import signal as _signal

        async def run():
            # 1. SIGTERM wait times out -> escalates to SIGKILL via os.killpg.
            stubborn = MagicMock()
            stubborn.returncode = None
            stubborn.pid = 424242
            wait_calls = {"n": 0}

            async def stubborn_wait():
                wait_calls["n"] += 1
                if wait_calls["n"] == 1:
                    await asyncio.sleep(5)
                stubborn.returncode = -9
                return -9

            stubborn.wait = stubborn_wait
            signals_sent = []

            def record_killpg(pid, sig):
                signals_sent.append((pid, sig))

            orig_wait_for = asyncio.wait_for

            async def fast_wait_for(coro, timeout):
                if wait_calls["n"] == 0:
                    return await orig_wait_for(coro, timeout=0.02)
                return await orig_wait_for(coro, timeout=timeout)

            with patch("os.killpg", side_effect=record_killpg), \
                 patch("duckduckgo_mcp_server.server.asyncio.wait_for", side_effect=fast_wait_for):
                await _terminate_subprocess(stubborn)

            self.assertEqual(
                signals_sent,
                [(424242, _signal.SIGTERM), (424242, _signal.SIGKILL)],
            )

            # 2. Cancelling _run_patchright_install terminates the subprocess and re-raises.
            with tempfile.TemporaryDirectory() as td:
                searcher = DuckDuckGoSearcher(
                    backend="browser",
                    browser_data_dir=os.path.join(td, "browsers"),
                )
                hang_proc = MagicMock()
                hang_proc.returncode = None
                hang_proc.pid = 515151
                started = asyncio.Event()

                async def hang_comm():
                    started.set()
                    await asyncio.sleep(30)
                    return b"", b""

                hang_proc.communicate = hang_comm
                term_mock = AsyncMock()
                with patch(
                    "asyncio.create_subprocess_exec",
                    new=AsyncMock(return_value=hang_proc),
                ), patch(
                    "duckduckgo_mcp_server.server._terminate_subprocess",
                    new=term_mock,
                ):
                    task = asyncio.create_task(searcher._run_patchright_install(force=True))
                    await asyncio.wait_for(started.wait(), timeout=2.0)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                term_mock.assert_awaited_once_with(hang_proc)

        asyncio.run(run())

    def test_run_patchright_install_retries_without_no_shell_on_unknown_option(self):
        with tempfile.TemporaryDirectory() as td:
            browsers_dir = os.path.join(td, "browsers")
            exp_dir = os.path.join(browsers_dir, "chromium-1248")
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_data_dir=browsers_dir,
            )
            bad_opt_proc = MagicMock()
            bad_opt_proc.returncode = 1
            bad_opt_proc.communicate = AsyncMock(
                return_value=(b"", b"error: unknown option '--no-shell'")
            )
            ok_proc = MagicMock()
            ok_proc.returncode = 0
            ok_proc.communicate = AsyncMock(return_value=(b"installed", b""))

            with patch(
                "asyncio.create_subprocess_exec",
                new=AsyncMock(side_effect=[bad_opt_proc, ok_proc]),
            ) as mock_exec, patch(
                "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                side_effect=[(False, exp_dir, "1248"), (True, exp_dir, "1248")],
            ):
                ran = asyncio.run(searcher.ensure_browser_installed(force=False))

            self.assertTrue(ran)
            self.assertEqual(mock_exec.await_count, 2)
            self.assertIn("--no-shell", mock_exec.await_args_list[0].args)
            self.assertNotIn("--no-shell", mock_exec.await_args_list[1].args)

    def test_get_browser_session_preflights_scrapling_session_and_heals_corrupt_binary(self):
        class ScraplingLikeSession(FakeBrowserSession):
            pass

        ScraplingLikeSession.__module__ = "scrapling.engines._browsers._stealth"

        with tempfile.TemporaryDirectory() as td:
            browsers_dir = os.path.join(td, "browsers")
            exp_dir = os.path.join(browsers_dir, "chromium-1248")
            searcher = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "profile"),
                browser_data_dir=browsers_dir,
                browser_auto_install=True,
            )
            # Case A: Preflight detects missing Chromium BEFORE session.start().
            events = []
            sess_a = ScraplingLikeSession()

            async def start_a():
                events.append("start")

            sess_a.start = start_a

            async def preflight_install(*, force=False):
                events.append(f"install:{force}")

            with patch.object(searcher, "_make_browser_session", return_value=sess_a), \
                 patch(
                     "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                     return_value=(False, exp_dir, "1248"),
                 ), patch.object(
                     searcher, "_await_browser_install", side_effect=preflight_install
                 ):
                got = asyncio.run(searcher._get_browser_session())

            self.assertIs(got, sess_a)
            self.assertEqual(events, ["install:False", "start"])

            # Case B: Corrupt binary fails start() with non-missing-string error (ENOEXEC);
            # reactive catch sees _is_patchright_chromium_installed() == False and heals.
            searcher._browser_session = None
            broken_b = ScraplingLikeSession()
            broken_b.start = AsyncMock(side_effect=OSError("Exec format error"))
            broken_b.close = AsyncMock()
            healed_b = ScraplingLikeSession()

            with patch.object(
                searcher, "_make_browser_session", side_effect=[broken_b, healed_b]
            ), patch(
                "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                side_effect=[(True, exp_dir, "1248"), (False, exp_dir, "1248")],
            ), patch.object(
                searcher, "_await_browser_install", new=AsyncMock()
            ) as mock_heal:
                got_b = asyncio.run(searcher._get_browser_session())

            self.assertIs(got_b, healed_b)
            mock_heal.assert_awaited_once_with(force=True)
            broken_b.close.assert_awaited_once()

    def test_custom_executable_hints_scrapling_env_and_real_patchright_spec(self):
        searcher_custom = DuckDuckGoSearcher(
            backend="browser",
            browser_executable_path="/opt/custom/chrome",
        )
        msg_custom = searcher_custom._browser_failure_message(
            RuntimeError("Executable doesn't exist at /opt/custom/chrome")
        )
        self.assertNotIn("patchright install", msg_custom)
        self.assertIn("DDG_BROWSER_EXECUTABLE_PATH", msg_custom)
        self.assertIn("/opt/custom/chrome", msg_custom)

        # SCRAPLING_EXECUTABLE_PATH alone also counts as a custom executable.
        with patch.dict(
            os.environ, {"SCRAPLING_EXECUTABLE_PATH": "/usr/bin/chromium"}, clear=False
        ):
            searcher_env = DuckDuckGoSearcher(backend="browser")
            self.assertTrue(searcher_env._uses_custom_browser_executable())
            self.assertFalse(asyncio.run(searcher_env.ensure_browser_installed(force=True)))
            msg_env = searcher_env._browser_failure_message(
                RuntimeError("Executable doesn't exist at /usr/bin/chromium")
            )
            self.assertNotIn("patchright install", msg_env)
            self.assertIn("/usr/bin/chromium", msg_env)

        # Smoke test _patchright_chromium_spec against the real installed patchright.
        spec = _patchright_chromium_spec()
        self.assertIsNotNone(spec)
        assert spec is not None
        self.assertTrue(spec["revision"].isdigit())
        self.assertTrue(os.path.isdir(spec["package_dir"]))

    def test_mcp_lifespan_closes_on_stdio_and_skips_during_http_lifespan(self):
        async def run():
            close_mock = AsyncMock()
            with patch.object(duckduckgo_mcp_server.server.searcher, "aclose", new=close_mock):
                # Single stdio / direct Client lifespan closes on exit.
                async with _mcp_lifespan(None):
                    close_mock.assert_not_awaited()
                self.assertEqual(close_mock.await_count, 1)

                # Nested direct clients only close on the outermost exit.
                async with _mcp_lifespan(None):
                    async with _mcp_lifespan(None):
                        pass
                    self.assertEqual(close_mock.await_count, 1)
                self.assertEqual(close_mock.await_count, 2)

                # While HTTP Starlette lifespan owns the server, per-connection
                # MCP lifespan exit (e.g. SSE disconnect) does not close searcher.
                with patch.object(duckduckgo_mcp_server.server, "_http_lifespan_active", True):
                    async with _mcp_lifespan(None):
                        pass
                self.assertEqual(close_mock.await_count, 2)

        asyncio.run(run())

    def test_browser_env_lock_serializes_concurrent_session_starts(self):
        with tempfile.TemporaryDirectory() as td:
            dir_a = os.path.join(td, "browsers-a")
            dir_b = os.path.join(td, "browsers-b")
            s_a = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "prof-a"),
                browser_data_dir=dir_a,
            )
            s_b = DuckDuckGoSearcher(
                backend="browser",
                browser_profile_dir=os.path.join(td, "prof-b"),
                browser_data_dir=dir_b,
            )
            observations: list[tuple[str, str | None, str | None]] = []

            def make_sess(label: str):
                sess = FakeBrowserSession()

                async def slow_start():
                    before = os.environ.get("PLAYWRIGHT_BROWSERS_PATH")
                    await asyncio.sleep(0.03)
                    after = os.environ.get("PLAYWRIGHT_BROWSERS_PATH")
                    observations.append((label, before, after))

                sess.start = slow_start
                return sess

            async def run():
                await asyncio.gather(
                    s_a._start_browser_session(make_sess("a")),
                    s_b._start_browser_session(make_sess("b")),
                )

            asyncio.run(run())
            obs_map = {label: (before, after) for label, before, after in observations}
            self.assertEqual(obs_map["a"], (os.path.abspath(dir_a), os.path.abspath(dir_a)))
            self.assertEqual(obs_map["b"], (os.path.abspath(dir_b), os.path.abspath(dir_b)))

    def test_profile_lock_unicode_pid_cmdline_matching_and_tilde_xdg_paths(self):
        # 1. Tilde expansion in XDG_DATA_HOME / XDG_STATE_HOME.
        with patch.dict(
            os.environ,
            {"XDG_DATA_HOME": "~/custom-xdg-data", "XDG_STATE_HOME": "~/custom-xdg-state"},
            clear=False,
        ), patch.object(sys, "platform", "linux"):
            data_dir = _default_browser_data_dir()
            prof_dir = _default_browser_profile_dir()
        home = os.path.expanduser("~")
        self.assertEqual(
            data_dir, os.path.join(home, "custom-xdg-data", "duckduckgo-mcp-server", "browsers")
        )
        self.assertEqual(
            prof_dir,
            os.path.join(home, "custom-xdg-state", "duckduckgo-mcp-server", "browser-profile"),
        )

        # 2. Exact --user-data-dir matching in /proc/<pid>/cmdline (no prefix false-positive).
        if os.path.isdir("/proc"):
            import io

            def _open_cmdline(payload: bytes):
                return lambda path, mode="r", *a, **kw: io.BytesIO(payload)

            with patch("builtins.open", side_effect=_open_cmdline(b"chrome\x00--user-data-dir=/tmp/prof-2\x00")):
                self.assertFalse(_is_pid_running_chromium_for_profile(1234, "/tmp/prof"))
            with patch("builtins.open", side_effect=_open_cmdline(b"chrome\x00--user-data-dir=/tmp/prof\x00")):
                self.assertTrue(_is_pid_running_chromium_for_profile(1234, "/tmp/prof"))
            with patch("builtins.open", side_effect=_open_cmdline(b"chrome\x00--user-data-dir\x00/tmp/prof\x00")):
                self.assertTrue(_is_pid_running_chromium_for_profile(1234, "/tmp/prof"))
            with patch("builtins.open", side_effect=_open_cmdline(b"")):
                self.assertFalse(_is_pid_running_chromium_for_profile(1234, "/tmp/prof"))

        # 3. Unicode digit in SingletonLock target is treated as stale without crashing.
        if sys.platform != "win32":
            import socket as _socket

            with tempfile.TemporaryDirectory() as profile_dir:
                lock = os.path.join(profile_dir, "SingletonLock")
                os.symlink(f"{_socket.gethostname()}-²", lock)
                self.assertTrue(_cleanup_stale_profile_locks(profile_dir))
                self.assertFalse(os.path.lexists(lock))

    def test_prune_obsolete_chromium_dirs_and_ownership_guard(self):
        with tempfile.TemporaryDirectory() as td:
            keep = os.path.join(td, "chromium-1248")
            old1 = os.path.join(td, "chromium-1200")
            old2 = os.path.join(td, "chromium-1187")
            ffmpeg = os.path.join(td, "ffmpeg-1013")
            other = os.path.join(td, "custom-folder")
            for p in (keep, old1, old2, ffmpeg, other):
                os.makedirs(p, exist_ok=True)
            symlink_old = os.path.join(td, "chromium-999")
            if sys.platform != "win32":
                os.symlink(other, symlink_old)

            removed = _prune_obsolete_chromium_dirs(td, "1248")
            self.assertEqual(sorted(removed), ["chromium-1187", "chromium-1200"])
            self.assertTrue(os.path.isdir(keep))
            self.assertFalse(os.path.exists(old1))
            self.assertFalse(os.path.exists(old2))
            self.assertTrue(os.path.isdir(ffmpeg))
            self.assertTrue(os.path.isdir(other))
            if sys.platform != "win32":
                self.assertTrue(os.path.islink(symlink_old))

            # Explicit browser_data_dir -> _owns_browser_data_dir is False (never prunes).
            explicit_old = os.path.join(td, "chromium-1100")
            os.makedirs(explicit_old, exist_ok=True)
            explicit_searcher = DuckDuckGoSearcher(backend="browser", browser_data_dir=td)
            self.assertFalse(explicit_searcher._owns_browser_data_dir)

            ok_proc = MagicMock()
            ok_proc.returncode = 0
            ok_proc.communicate = AsyncMock(return_value=(b"", b""))
            with patch(
                "asyncio.create_subprocess_exec", new=AsyncMock(return_value=ok_proc)
            ), patch(
                "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                return_value=(True, keep, "1248"),
            ):
                asyncio.run(explicit_searcher._run_patchright_install(force=True))
            self.assertTrue(os.path.isdir(explicit_old))

            # Default XDG_DATA_HOME dir -> _owns_browser_data_dir is True (prunes old revisions).
            xdg_root = os.path.join(td, "xdg-data")
            env_clean = {
                k: v for k, v in os.environ.items() if k != "PLAYWRIGHT_BROWSERS_PATH"
            }
            env_clean["XDG_DATA_HOME"] = xdg_root
            with patch.dict(os.environ, env_clean, clear=True), \
                 patch.object(sys, "platform", "linux"):
                owned_searcher = DuckDuckGoSearcher(backend="browser")
            self.assertTrue(owned_searcher._owns_browser_data_dir)
            owned_keep = os.path.join(owned_searcher.browser_data_dir, "chromium-1248")
            owned_old = os.path.join(owned_searcher.browser_data_dir, "chromium-1100")
            os.makedirs(owned_keep, exist_ok=True)
            os.makedirs(owned_old, exist_ok=True)
            with patch(
                "asyncio.create_subprocess_exec", new=AsyncMock(return_value=ok_proc)
            ), patch(
                "duckduckgo_mcp_server.server._is_patchright_chromium_installed",
                return_value=(True, owned_keep, "1248"),
            ):
                asyncio.run(owned_searcher._run_patchright_install(force=True))
            self.assertTrue(os.path.isdir(owned_keep))
            self.assertFalse(os.path.exists(owned_old))


class TestSpaParsingAndChallengeDetection(unittest.TestCase):
    """Rendered SPA fixtures gate parsing and DDG anomaly classification."""

    def test_parse_spa_results_fixture(self):
        html = _load_fixture("ddg_spa_results.html")
        results = _parse_spa_search_results(html, 10)
        self.assertEqual(len(results), 2, "the y.js ad row must be skipped")
        self.assertEqual(results[0].title, "Python Asyncio Tutorial")
        self.assertEqual(results[0].link, "https://docs.python.org/3/howto/asyncio.html")
        self.assertEqual(
            results[0].snippet,
            "The asyncio library provides a framework for writing concurrent code.",
        )
        self.assertEqual(
            results[1].link, "https://realpython.com/async-io-python/?ref=ddg&x=1"
        )
        self.assertEqual(results[1].position, 2)

    def test_parse_spa_results_respects_max_results(self):
        html = _load_fixture("ddg_spa_results.html")
        self.assertEqual(len(_parse_spa_search_results(html, 1)), 1)
        self.assertEqual(_parse_spa_search_results(html, 0), [])

    def test_challenge_fixture_is_detected(self):
        html = _load_fixture("ddg_spa_challenge.html")
        self.assertTrue(_is_ddg_challenge(200, html))
        self.assertTrue(_is_ddg_challenge(202, "<html></html>"))
        self.assertTrue(_is_ddg_challenge(403, ""))
        self.assertTrue(_is_ddg_challenge(418, ""))
        self.assertTrue(
            _is_ddg_challenge(200, "<html>ok</html>", "https://duckduckgo.com/static-pages/home-error/418.html")
        )
        self.assertTrue(_is_ddg_challenge(200, "<p>Unfortunately, bots use DuckDuckGo too.</p>"))
        self.assertTrue(_is_ddg_challenge(200, "<p>Select all squares containing a duck</p>"))

    def test_normal_fixture_is_not_challenged(self):
        html = _load_fixture("ddg_spa_results.html")
        self.assertFalse(_is_ddg_challenge(200, html, "https://duckduckgo.com/?q=test&ia=web"))
        self.assertFalse(_is_spa_no_results(html))

    def test_anomaly_css_class_is_not_a_challenge(self):
        """Normal SPA bundles include .anomaly-modal__modal CSS; that is not a CAPTCHA."""
        html = (
            "<html><head><style>.anomaly-modal__modal { color: #e8e8e8; }</style></head>"
            "<body><article data-testid=\"result\">ok</article></body></html>"
        )
        self.assertFalse(_is_ddg_challenge(200, html, "https://duckduckgo.com/?q=test&ia=web"))

    def test_no_results_fixture(self):
        html = _load_fixture("ddg_spa_no_results.html")
        self.assertTrue(_is_spa_no_results(html))
        self.assertEqual(_parse_spa_search_results(html, 10), [])


class TestIsBlockedSearchBody(unittest.TestCase):
    """Unit tests for _is_blocked_search_body() detection signals."""

    def test_blocked_sorry_message(self):
        self.assertTrue(
            _is_blocked_search_body(
                "<html><body>Sorry... your search was blocked</body></html>"
            )
        )

    def test_blocked_cf_mitigated(self):
        self.assertTrue(
            _is_blocked_search_body("<html><body>cf-mitigated:challenge</body></html>")
        )

    def test_blocked_just_a_moment(self):
        self.assertTrue(_is_blocked_search_body("<html><body>Just a moment...</body></html>"))

    def test_blocked_checking_browser(self):
        self.assertTrue(
            _is_blocked_search_body(
                "<html><body>Checking your browser before accessing</body></html>"
            )
        )

    def test_blocked_antibot_page(self):
        self.assertTrue(_is_blocked_search_body("<html><body>antibot-page</body></html>"))

    def test_not_blocked_normal_html(self):
        html = '<html><body><div class="result"><h2 class="result__title"><a href="https://example.com">Result</a></h2></div></body></html>'
        self.assertFalse(_is_blocked_search_body(html))

    def test_not_blocked_empty_string(self):
        self.assertFalse(_is_blocked_search_body(""))

    def test_not_blocked_none(self):
        self.assertFalse(_is_blocked_search_body(None))

    def test_checks_first_8k_chars_only(self):
        """Only the first 8192 chars are checked for block signals."""
        padding = "A" * 9000
        html = padding + "Sorry, your search was blocked"
        self.assertFalse(_is_blocked_search_body(html))


def _serve_html(html_content):
    """Spin up a throwaway local HTTP server serving html_content. Returns (url, stop_fn)."""

    class SimpleHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-type", "text/html")
            self.end_headers()
            self.wfile.write(html_content.encode("utf-8"))

        def log_message(self, format, *args):
            return

    server = HTTPServer(("127.0.0.1", 0), SimpleHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    url = f"http://127.0.0.1:{server.server_address[1]}"

    def stop():
        server.shutdown()
        thread.join()

    return url, stop


# Backends to exercise in the parameterized fetcher tests. curl is only included
# when curl_cffi is actually installed (the optional [browser] extra).
_FETCH_BACKENDS_FOR_TESTING = ["httpx"] + (["curl"] if HAS_CURL_CFFI else [])


class TestWebContentFetcher(unittest.TestCase):
    def test_fetch_and_parse_extracts_clean_text(self):
        html_content = """
        <html>
            <head>
                <title>Example</title>
                <script>console.log('ignored');</script>
                <style>body { background: #fff; }</style>
            </head>
            <body>
                <nav>Navigation</nav>
                <header>Header</header>
                <h1>Sample Heading</h1>
                <p>Some meaningful paragraph.</p>
                <footer>Footer</footer>
            </body>
        </html>
        """

        url, stop = _serve_html(html_content)
        try:
            for backend in _FETCH_BACKENDS_FOR_TESTING:
                with self.subTest(backend=backend):
                    # Local server is on 127.0.0.1, so opt into private URLs.
                    fetcher = WebContentFetcher(backend=backend, allow_private_urls=True)
                    text = asyncio.run(fetcher.fetch_and_parse(url, DummyCtx()))
                    self.assertIn("Sample Heading", text)
                    self.assertIn("Some meaningful paragraph.", text)
                    self.assertNotIn("Navigation", text)
                    self.assertNotIn("console.log", text)
        finally:
            stop()

    def test_fetch_and_parse_pagination(self):
        html_content = "<html><body><p>" + "A" * 100 + "</p></body></html>"
        url, stop = _serve_html(html_content)
        try:
            for backend in _FETCH_BACKENDS_FOR_TESTING:
                with self.subTest(backend=backend):
                    fetcher = WebContentFetcher(backend=backend, allow_private_urls=True)
                    # Fetch first 50 chars
                    text = asyncio.run(
                        fetcher.fetch_and_parse(url, DummyCtx(), start_index=0, max_length=50)
                    )
                    self.assertIn("start_index=50 to see more", text)
                    self.assertIn("of 100 total", text)
                    # Fetch from offset 50
                    text = asyncio.run(
                        fetcher.fetch_and_parse(url, DummyCtx(), start_index=50, max_length=50)
                    )
                    self.assertNotIn("to see more", text)
                    self.assertIn("of 100 total", text)
        finally:
            stop()


class TestWebContentFetcherCache(unittest.TestCase):
    def test_pagination_reuses_one_download(self):
        html = "<html><body><p>" + "A" * 100 + "</p></body></html>"
        fetcher = WebContentFetcher(backend="httpx", allow_private_urls=True)
        fetch_count = {"n": 0}

        async def fake_httpx(url):
            fetch_count["n"] += 1
            return html

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx):
            first = asyncio.run(
                fetcher.fetch_and_parse("https://example.com/page", DummyCtx(), start_index=0, max_length=50)
            )
            second = asyncio.run(
                fetcher.fetch_and_parse("https://example.com/page", DummyCtx(), start_index=50, max_length=50)
            )

        self.assertEqual(fetch_count["n"], 1)
        self.assertIn("cache=miss", first)
        self.assertIn("cache=hit", second)
        self.assertIn("start_index=50 to see more", first)
        self.assertNotIn("to see more", second)

    def test_disabled_cache_refetches(self):
        html = "<html><body><p>Hello</p></body></html>"
        fetcher = WebContentFetcher(
            backend="httpx", allow_private_urls=True, cache_ttl=0
        )
        fetch_count = {"n": 0}

        async def fake_httpx(url):
            fetch_count["n"] += 1
            return html

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx):
            asyncio.run(fetcher.fetch_and_parse("https://example.com/page", DummyCtx()))
            asyncio.run(fetcher.fetch_and_parse("https://example.com/page", DummyCtx()))

        self.assertEqual(fetch_count["n"], 2)

    def test_errors_are_not_cached(self):
        fetcher = WebContentFetcher(backend="httpx", allow_private_urls=True)
        calls = {"n": 0}

        async def fake_httpx(url):
            calls["n"] += 1
            raise httpx.TimeoutException("timed out")

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx):
            first = asyncio.run(fetcher.fetch_and_parse("https://example.com/page", DummyCtx()))
            second = asyncio.run(fetcher.fetch_and_parse("https://example.com/page", DummyCtx()))

        self.assertEqual(calls["n"], 2)
        self.assertTrue(first.startswith("Error"))
        self.assertTrue(second.startswith("Error"))
        self.assertEqual(len(fetcher.cache), 0)

    def test_cache_hit_skips_rate_limiter(self):
        html = "<html><body><p>Cached</p></body></html>"
        fetcher = WebContentFetcher(backend="httpx", allow_private_urls=True)
        limiter_calls = {"n": 0}
        original_acquire = fetcher.rate_limiter.acquire

        async def counting_acquire():
            limiter_calls["n"] += 1
            await original_acquire()

        async def fake_httpx(url):
            return html

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx), \
             patch.object(fetcher.rate_limiter, "acquire", side_effect=counting_acquire):
            asyncio.run(fetcher.fetch_and_parse("https://example.com/page", DummyCtx()))
            asyncio.run(fetcher.fetch_and_parse("https://example.com/page", DummyCtx()))

        self.assertEqual(limiter_calls["n"], 1)

    def test_fragment_does_not_split_cache_entries(self):
        html = "<html><body><p>Same page</p></body></html>"
        fetcher = WebContentFetcher(backend="httpx", allow_private_urls=True)
        fetch_count = {"n": 0}

        async def fake_httpx(url):
            fetch_count["n"] += 1
            return html

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx):
            asyncio.run(fetcher.fetch_and_parse("https://example.com/a#one", DummyCtx()))
            asyncio.run(fetcher.fetch_and_parse("https://example.com/a#two", DummyCtx()))

        self.assertEqual(fetch_count["n"], 1)


_ARTICLE_HTML = """
<html>
  <body>
    <nav>Site Nav</nav>
    <aside>Related junk</aside>
    <article>
      <h1>Primary Title</h1>
      <p>The real article paragraph with <a href="https://ex.com/more">a link</a>.</p>
      <ul>
        <li>First item</li>
        <li>Second item</li>
      </ul>
      <pre>code_sample()</pre>
    </article>
    <footer>Copyright</footer>
  </body>
</html>
"""


class TestParseModes(unittest.TestCase):
    def test_supported_modes(self):
        self.assertEqual(SUPPORTED_PARSE_MODES, ("text", "main", "markdown"))

    def test_text_mode_includes_non_chrome_siblings(self):
        # aside is now treated as chrome and stripped; leftover non-article
        # text still appears in text mode when it is not chrome.
        html = "<html><body><article><p>Inside</p></article><section>Outside section</section></body></html>"
        text = _html_to_text(html, "text")
        self.assertIn("Inside", text)
        self.assertIn("Outside section", text)

    def test_main_mode_drops_sidebar_and_keeps_article(self):
        text = _html_to_text(_ARTICLE_HTML, "main")
        self.assertIn("Primary Title", text)
        self.assertIn("real article paragraph", text)
        self.assertNotIn("Site Nav", text)
        self.assertNotIn("Related junk", text)
        self.assertNotIn("Copyright", text)

    def test_markdown_mode_preserves_structure(self):
        md = _html_to_text(_ARTICLE_HTML, "markdown")
        self.assertIn("# Primary Title", md)
        self.assertIn("[a link](https://ex.com/more)", md)
        self.assertIn("- First item", md)
        self.assertIn("- Second item", md)
        self.assertIn("```", md)
        self.assertIn("code_sample()", md)
        self.assertNotIn("Site Nav", md)
        self.assertNotIn("Related junk", md)

    def test_markdown_href_allows_only_http_https(self):
        self.assertEqual(_safe_markdown_href("https://ex.com/a"), "https://ex.com/a")
        self.assertEqual(_safe_markdown_href("http://ex.com/a"), "http://ex.com/a")
        self.assertIsNone(_safe_markdown_href("javascript:alert(1)"))
        self.assertIsNone(_safe_markdown_href("data:text/html,x"))
        self.assertIsNone(_safe_markdown_href("/relative"))
        self.assertIsNone(_safe_markdown_href("https://ex.com/a\n) extra"))

    def test_markdown_mode_drops_javascript_links(self):
        html = (
            "<html><body><article><p>See "
            '<a href="javascript:alert(1)">bad</a> and '
            '<a href="https://ok.example/x">good</a>.'
            "</p></article></body></html>"
        )
        md = _html_to_text(html, "markdown")
        self.assertNotIn("javascript:", md)
        self.assertIn("[good](https://ok.example/x)", md)
        self.assertIn("bad", md)

    def test_main_mode_falls_back_to_body_without_container(self):
        html = (
            "<html><head><title>T</title></head><body><nav>Menu</nav>"
            "<div><p>Left column</p></div><div><p>Right column</p></div>"
            "</body></html>"
        )
        text = _html_to_text(html, "main")
        self.assertIn("Left column", text)
        self.assertIn("Right column", text)
        self.assertNotIn("Menu", text)

    def test_unknown_mode_raises(self):
        with self.assertRaises(ValueError):
            _html_to_text("<p>x</p>", "bogus")

    def test_init_rejects_unknown_parse_mode(self):
        with self.assertRaises(ValueError):
            WebContentFetcher(parse_mode="bogus")

    def test_per_call_unknown_parse_mode_returns_error(self):
        fetcher = WebContentFetcher()
        result = asyncio.run(
            fetcher.fetch_and_parse("https://example.com", DummyCtx(), parse_mode="bogus")
        )
        self.assertIn("Unknown parse_mode", result)

    def test_parse_modes_use_separate_cache_entries(self):
        fetcher = WebContentFetcher(backend="httpx", allow_private_urls=True)
        fetch_count = {"n": 0}

        async def fake_httpx(url):
            fetch_count["n"] += 1
            return _ARTICLE_HTML

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx):
            text = asyncio.run(
                fetcher.fetch_and_parse("https://example.com/a", DummyCtx(), parse_mode="text")
            )
            main = asyncio.run(
                fetcher.fetch_and_parse("https://example.com/a", DummyCtx(), parse_mode="main")
            )
            again = asyncio.run(
                fetcher.fetch_and_parse("https://example.com/a", DummyCtx(), parse_mode="text")
            )

        self.assertEqual(fetch_count["n"], 2)
        # The historical trailer is unchanged in the default mode.
        self.assertNotIn("parse=", text)
        self.assertIn("parse=main", main)
        self.assertIn("cache=hit", again)

def _patch_backend_client(backend, *, get_return_value=None, get_side_effect=None):
    """Return a context manager that patches the HTTP client for the given backend.

    - "httpx": patches `httpx.AsyncClient`.
    - "curl":  patches `curl_cffi.requests.AsyncSession`.
    Both are patched with an AsyncMock whose .get() uses the provided return/side-effect.
    """
    mock_client = AsyncMock()
    if get_side_effect is not None:
        mock_client.get = AsyncMock(side_effect=get_side_effect)
    else:
        mock_client.get = AsyncMock(return_value=get_return_value)
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)

    if backend == "httpx":
        return patch("httpx.AsyncClient", return_value=mock_client)
    elif backend == "curl":
        return patch("curl_cffi.requests.AsyncSession", return_value=mock_client)
    raise ValueError(f"no patcher for backend {backend!r}")


class TestWebContentFetcherErrors(unittest.TestCase):
    def test_fetch_returns_error_on_timeout(self):
        for backend in _FETCH_BACKENDS_FOR_TESTING:
            with self.subTest(backend=backend):
                # These mock the HTTP client; skip the SSRF guard (no real DNS).
                fetcher = WebContentFetcher(backend=backend, allow_private_urls=True)
                # Use an exception whose type-name triggers the server's curl-path
                # error handling without needing curl_cffi's exception hierarchy.
                exc = httpx.TimeoutException("timed out") if backend == "httpx" else TimeoutError("timed out")
                with _patch_backend_client(backend, get_side_effect=exc):
                    result = asyncio.run(
                        fetcher.fetch_and_parse("https://example.com", DummyCtx())
                    )
                self.assertTrue(result.startswith("Error"), f"got: {result!r}")
                self.assertIn("timed out", result.lower())

    def test_fetch_returns_error_on_http_error(self):
        for backend in _FETCH_BACKENDS_FOR_TESTING:
            with self.subTest(backend=backend):
                # These mock the HTTP client; skip the SSRF guard (no real DNS).
                fetcher = WebContentFetcher(backend=backend, allow_private_urls=True)
                mock_resp = MagicMock()
                mock_resp.status_code = 500
                mock_resp.request = MagicMock()
                if backend == "httpx":
                    err = httpx.HTTPStatusError("server error", request=mock_resp.request, response=mock_resp)
                else:
                    err = RuntimeError("curl http 500")
                mock_resp.raise_for_status = MagicMock(side_effect=err)
                with _patch_backend_client(backend, get_return_value=mock_resp):
                    result = asyncio.run(
                        fetcher.fetch_and_parse("https://example.com", DummyCtx())
                    )
                self.assertTrue(result.startswith("Error"), f"got: {result!r}")

    def test_fetch_handles_malformed_html(self):
        for backend in _FETCH_BACKENDS_FOR_TESTING:
            with self.subTest(backend=backend):
                # These mock the HTTP client; skip the SSRF guard (no real DNS).
                fetcher = WebContentFetcher(backend=backend, allow_private_urls=True)
                mock_resp = MagicMock()
                mock_resp.text = "<<<not valid>>>"
                mock_resp.status_code = 200
                mock_resp.raise_for_status = MagicMock()
                with _patch_backend_client(backend, get_return_value=mock_resp):
                    result = asyncio.run(
                        fetcher.fetch_and_parse("https://example.com", DummyCtx())
                    )
                # Should not crash - returns some text (possibly empty or with metadata)
                self.assertIsInstance(result, str)


class TestWebContentFetcherBackend(unittest.TestCase):
    def test_init_rejects_unknown_backend(self):
        with self.assertRaises(ValueError):
            WebContentFetcher(backend="bogus")

    def test_default_backend_is_httpx(self):
        self.assertEqual(WebContentFetcher().default_backend, "httpx")

    def test_supported_backends_tuple(self):
        self.assertEqual(SUPPORTED_FETCH_BACKENDS, ("httpx", "curl", "auto"))

    def test_per_call_backend_overrides_default(self):
        """default=httpx, pass backend='curl' per-call → curl path is exercised."""
        fetcher = WebContentFetcher(backend="httpx")
        ctx = DummyCtx()
        called = {"httpx": False, "curl": False}

        async def fake_httpx(url):
            called["httpx"] = True
            return "<html><body><p>from httpx</p></body></html>"

        async def fake_curl(url):
            called["curl"] = True
            return "<html><body><p>from curl</p></body></html>"

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx), \
             patch.object(fetcher, "_fetch_curl", side_effect=fake_curl):
            text = asyncio.run(
                fetcher.fetch_and_parse("https://example.com", ctx, backend="curl")
            )

        self.assertFalse(called["httpx"])
        self.assertTrue(called["curl"])
        self.assertIn("from curl", text)

    def test_per_call_unknown_backend_returns_error(self):
        fetcher = WebContentFetcher()
        result = asyncio.run(
            fetcher.fetch_and_parse("https://example.com", DummyCtx(), backend="bogus")
        )
        self.assertIn("Unknown fetch backend", result)

    def test_curl_backend_missing_dependency_error(self):
        """If curl_cffi isn't importable, curl backend returns a helpful install hint."""
        fetcher = WebContentFetcher(backend="curl")
        # Make the lazy `from curl_cffi.requests import AsyncSession` raise ImportError.
        with patch.dict(sys.modules, {"curl_cffi": None, "curl_cffi.requests": None}):
            result = asyncio.run(
                fetcher.fetch_and_parse("https://example.com", DummyCtx())
            )
        self.assertIn("Error", result)
        self.assertIn("pip install", result)
        self.assertIn("[curl]", result)


class TestWebContentFetcherAutoFallback(unittest.TestCase):
    def test_auto_uses_httpx_when_successful(self):
        fetcher = WebContentFetcher(backend="auto")
        called = {"httpx": 0, "curl": 0}

        async def fake_httpx(url):
            called["httpx"] += 1
            return "<html><body><p>ok from httpx</p></body></html>"

        async def fake_curl(url):
            called["curl"] += 1
            return "<html><body><p>from curl</p></body></html>"

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx), \
             patch.object(fetcher, "_fetch_curl", side_effect=fake_curl):
            text = asyncio.run(fetcher.fetch_and_parse("https://example.com", DummyCtx()))

        self.assertEqual(called["httpx"], 1)
        self.assertEqual(called["curl"], 0)
        self.assertIn("ok from httpx", text)

    def test_auto_falls_back_on_403(self):
        fetcher = WebContentFetcher(backend="auto")
        called = {"curl": 0}

        mock_resp = MagicMock()
        mock_resp.status_code = 403
        err = httpx.HTTPStatusError("forbidden", request=MagicMock(), response=mock_resp)

        async def fake_httpx(url):
            raise err

        async def fake_curl(url):
            called["curl"] += 1
            return "<html><body><p>rescued by curl</p></body></html>"

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx), \
             patch.object(fetcher, "_fetch_curl", side_effect=fake_curl):
            text = asyncio.run(fetcher.fetch_and_parse("https://example.com", DummyCtx()))

        self.assertEqual(called["curl"], 1)
        self.assertIn("rescued by curl", text)

    def test_auto_falls_back_on_cloudflare_challenge(self):
        fetcher = WebContentFetcher(backend="auto")
        called = {"curl": 0}

        async def fake_httpx(url):
            return (
                "<html><head><title>Just a moment...</title></head>"
                "<body>Enable JavaScript and cookies to continue</body></html>"
            )

        async def fake_curl(url):
            called["curl"] += 1
            return "<html><body><p>real content</p></body></html>"

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx), \
             patch.object(fetcher, "_fetch_curl", side_effect=fake_curl):
            text = asyncio.run(fetcher.fetch_and_parse("https://example.com", DummyCtx()))

        self.assertEqual(called["curl"], 1)
        self.assertIn("real content", text)

    def test_auto_reraises_non_403_http_error(self):
        """A 500 under auto should NOT trigger curl fallback — only 403/CF signals do."""
        fetcher = WebContentFetcher(backend="auto")
        called = {"curl": 0}

        mock_resp = MagicMock()
        mock_resp.status_code = 500
        err = httpx.HTTPStatusError("server error", request=MagicMock(), response=mock_resp)

        async def fake_httpx(url):
            raise err

        async def fake_curl(url):
            called["curl"] += 1
            return "<html></html>"

        with patch.object(fetcher, "_fetch_httpx", side_effect=fake_httpx), \
             patch.object(fetcher, "_fetch_curl", side_effect=fake_curl):
            result = asyncio.run(fetcher.fetch_and_parse("https://example.com", DummyCtx()))

        self.assertEqual(called["curl"], 0)
        self.assertTrue(result.startswith("Error"))


class TestSSRFGuard(unittest.TestCase):
    def _assert_blocked(self, url):
        with self.assertRaises(BlockedURLError):
            asyncio.run(_validate_public_url(url))

    def test_rejects_loopback_ip(self):
        self._assert_blocked("http://127.0.0.1/")
        self._assert_blocked("http://127.0.0.1:8080/latest/meta-data/")

    def test_rejects_localhost_hostname(self):
        self._assert_blocked("http://localhost/")
        self._assert_blocked("https://sub.localhost/")

    def test_rejects_cloud_metadata_ip(self):
        self._assert_blocked("http://169.254.169.254/latest/meta-data/")

    def test_rejects_private_ips(self):
        for host in ("10.0.0.1", "192.168.1.1", "172.16.5.4"):
            with self.subTest(host=host):
                self._assert_blocked(f"http://{host}/")

    def test_rejects_unspecified_and_ipv6_loopback(self):
        self._assert_blocked("http://0.0.0.0/")
        self._assert_blocked("http://[::1]/")

    def test_rejects_ipv4_mapped_ipv6_loopback(self):
        # Either resolves to an IPv4 loopback or fails to resolve — both are blocked.
        self._assert_blocked("http://[::ffff:127.0.0.1]/")

    def test_rejects_cgnat_shared_address_space(self):
        # RFC 6598 100.64.0.0/10 is not is_private/is_reserved but is non-global;
        # it's used by CGNAT and overlay networks like Tailscale.
        self._assert_blocked("http://100.64.0.1/")
        self._assert_blocked("http://100.127.255.254/")

    def test_rejects_invalid_port(self):
        # An out-of-range port makes urllib's .port raise ValueError; the guard
        # should surface a clean BlockedURLError, not a generic failure.
        self._assert_blocked("http://example.com:99999/")

    def test_rejects_non_http_scheme(self):
        self._assert_blocked("file:///etc/passwd")
        self._assert_blocked("ftp://example.com/x")
        self._assert_blocked("gopher://127.0.0.1/")

    def test_allows_public_ip_literals(self):
        # Public IPs must pass. IP literals avoid a real DNS lookup.
        for url in ("http://1.1.1.1/", "https://8.8.8.8/"):
            with self.subTest(url=url):
                asyncio.run(_validate_public_url(url))  # must not raise

    def test_fetch_content_blocks_localhost_by_default(self):
        fetcher = WebContentFetcher()
        result = asyncio.run(fetcher.fetch_and_parse("http://127.0.0.1:9/", DummyCtx()))
        self.assertIn("Refusing to fetch", result)
        self.assertIn("allow_private_urls=True", result)

    def test_fetch_content_blocks_metadata_by_default(self):
        fetcher = WebContentFetcher()
        result = asyncio.run(
            fetcher.fetch_and_parse("http://169.254.169.254/latest/meta-data/", DummyCtx())
        )
        self.assertIn("Refusing to fetch", result)

    def test_fetch_content_allows_private_when_opted_in(self):
        html = "<html><body><h1>Internal OK</h1></body></html>"
        url, stop = _serve_html(html)
        try:
            fetcher = WebContentFetcher(allow_private_urls=True)
            result = asyncio.run(fetcher.fetch_and_parse(url, DummyCtx()))
            self.assertIn("Internal OK", result)
        finally:
            stop()

    def test_redirect_to_private_is_blocked(self):
        """A public entry URL that 302-redirects to a private host is blocked mid-hop."""
        fetcher = WebContentFetcher()  # default-deny
        redirect_resp = MagicMock()
        redirect_resp.status_code = 302
        redirect_resp.headers = {"location": "http://127.0.0.1/secret"}

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=redirect_resp)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client):
            result = asyncio.run(fetcher.fetch_and_parse("http://1.1.1.1/", DummyCtx()))

        self.assertIn("Refusing to fetch", result)
        self.assertIn("127.0.0.1", result)


def _setup_mock_mcp_for_http(mock_mcp):
    sse_app = MagicMock()
    sse_app.router.lifespan_context = MagicMock(name="sse_lifespan")
    http_app = MagicMock()
    http_app.router.lifespan_context = MagicMock(name="http_lifespan")

    mock_mcp.sse_app.return_value = sse_app
    mock_mcp.streamable_http_app.return_value = http_app
    sse_app.routes = []
    http_app.routes = []
    return sse_app, http_app


class TestMainCliArgs(unittest.TestCase):
    def test_main_parses_search_backend_flag(self):
        with patch.object(sys, "argv", ["duckduckgo-mcp-server", "--search-backend", "curl"]), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
            duckduckgo_mcp_server.server.main()
            mock_mcp.run.assert_called_once()
        self.assertEqual(duckduckgo_mcp_server.server.searcher.backend, "curl")

    def test_main_parses_search_backend_browser(self):
        with patch.object(sys, "argv", ["duckduckgo-mcp-server", "--search-backend", "browser"]), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
            duckduckgo_mcp_server.server.main()
            mock_mcp.run.assert_called_once()
        self.assertEqual(duckduckgo_mcp_server.server.searcher.backend, "browser")

    def test_main_defaults_search_backend_to_browser(self):
        with patch.object(sys, "argv", ["duckduckgo-mcp-server"]), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
            duckduckgo_mcp_server.server.main()
            mock_mcp.run.assert_called_once()
        self.assertEqual(duckduckgo_mcp_server.server.searcher.backend, "browser")

    def test_main_rejects_invalid_search_backend(self):
        with patch.object(sys, "argv", ["duckduckgo-mcp-server", "--search-backend", "invalid"]), \
             patch("duckduckgo_mcp_server.server.mcp"):
            with self.assertRaises(SystemExit):
                duckduckgo_mcp_server.server.main()

    def test_main_stdio_rejects_mixed_with_http(self):
        for bad_transports in [
            ["stdio", "sse"],
            ["stdio", "streamable-http"],
            ["stdio", "sse", "streamable-http"],
        ]:
            with self.subTest(transports=bad_transports):
                argv = ["duckduckgo-mcp-server", "--transport"] + bad_transports
                with patch.object(sys, "argv", argv), \
                     patch("duckduckgo_mcp_server.server.mcp"):
                    with self.assertRaises(SystemExit):
                        duckduckgo_mcp_server.server.main()

    def test_main_applies_host_and_port_to_apps(self):
        argv = [
            "duckduckgo-mcp-server",
            "--transport", "streamable-http",
            "--host", "0.0.0.0",
            "--port", "7070",
        ]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run") as mock_uvicorn_run:
            _setup_mock_mcp_for_http(mock_mcp)
            duckduckgo_mcp_server.server.main()
            # The bind host reaches both app factories (it decides whether the
            # SDK auto-enables DNS-rebinding protection); the port goes to uvicorn.
            self.assertEqual(mock_mcp.sse_app.call_args.kwargs["host"], "0.0.0.0")
            self.assertEqual(mock_mcp.streamable_http_app.call_args.kwargs["host"], "0.0.0.0")
            mock_uvicorn_run.assert_called_once()
            call_kwargs = mock_uvicorn_run.call_args.kwargs
            self.assertEqual(call_kwargs["host"], "0.0.0.0")
            self.assertEqual(call_kwargs["port"], 7070)

    def test_main_route_dedup_prevents_duplicates(self):
        argv = ["duckduckgo-mcp-server", "--transport", "sse", "streamable-http"]
        async def handler(request):
            pass
        shared = StarletteRoute("/common", handler, methods=["GET"])
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run") as mock_uvicorn_run:
            sse_app, http_app = _setup_mock_mcp_for_http(mock_mcp)
            sse_app.routes = [shared]
            http_app.routes = [shared]
            duckduckgo_mcp_server.server.main()
            app = mock_uvicorn_run.call_args[0][0]
            matching = [
                r for r in app.routes
                if isinstance(r, StarletteRoute) and r.path == "/common" and "GET" in r.methods
            ]
            self.assertEqual(len(matching), 1, "Same (path, method) should be deduplicated")

    def test_main_route_dedup_allows_different_methods(self):
        argv = ["duckduckgo-mcp-server", "--transport", "sse", "streamable-http"]
        async def handler(request):
            pass
        get_route = StarletteRoute("/common", handler, methods=["GET"])
        post_route = StarletteRoute("/common", handler, methods=["POST"])
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run") as mock_uvicorn_run:
            sse_app, http_app = _setup_mock_mcp_for_http(mock_mcp)
            sse_app.routes = [get_route]
            http_app.routes = [post_route]
            duckduckgo_mcp_server.server.main()
            app = mock_uvicorn_run.call_args[0][0]
            matching = [
                r for r in app.routes
                if isinstance(r, StarletteRoute) and r.path == "/common"
            ]
            self.assertEqual(len(matching), 2, "Same path with different methods should both be added")
            self.assertTrue(any("GET" in r.methods for r in matching))
            self.assertTrue(any("POST" in r.methods for r in matching))

    def test_main_lifespan_selection(self):
        for transports in (
            ["sse"],
            ["streamable-http"],
            ["sse", "streamable-http"],
        ):
            with self.subTest(transports=transports):
                argv = ["duckduckgo-mcp-server", "--transport"] + transports
                with patch.object(sys, "argv", argv), \
                     patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
                     patch("uvicorn.run") as mock_uvicorn_run:
                    sse_app, http_app = _setup_mock_mcp_for_http(mock_mcp)
                    duckduckgo_mcp_server.server.main()
                    app = mock_uvicorn_run.call_args[0][0]
                    lifespan = app.router.lifespan_context
                    # Every transport selection is wrapped so browser cleanup runs
                    # on shutdown; the wrapper is never one of the raw SDK/mock
                    # lifespans.
                    self.assertTrue(callable(lifespan))
                    self.assertIsNot(lifespan, sse_app.router.lifespan_context)
                    self.assertIsNot(lifespan, http_app.router.lifespan_context)

    def test_main_lifespan_closes_browser_on_shutdown(self):
        from contextlib import asynccontextmanager

        events = []

        @asynccontextmanager
        async def fake_lifespan(app):
            events.append("enter")
            try:
                yield
            finally:
                events.append("exit")

        argv = ["duckduckgo-mcp-server", "--transport", "streamable-http"]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run") as mock_uvicorn_run, \
             patch.object(
                 duckduckgo_mcp_server.server.searcher,
                 "start_background_browser_ensure",
                 return_value=None,
             ) as mock_bg_ensure, \
             patch.object(
                 duckduckgo_mcp_server.server.searcher,
                 "aclose",
                 new=AsyncMock(),
             ) as mock_aclose:
            _sse_app, http_app = _setup_mock_mcp_for_http(mock_mcp)
            http_app.router.lifespan_context = fake_lifespan
            duckduckgo_mcp_server.server.main()
            app = mock_uvicorn_run.call_args[0][0]

            async def run():
                async with app.router.lifespan_context(app):
                    events.append("body")

            asyncio.run(run())

        self.assertEqual(events, ["enter", "body", "exit"])
        mock_bg_ensure.assert_called_once()
        mock_aclose.assert_awaited_once()

    def test_main_stdio_rejects_host_port(self):
        for bad_arg in (
            ["--host", "0.0.0.0"],
            ["--port", "7070"],
            ["--host", "0.0.0.0", "--port", "7070"],
        ):
            with self.subTest(bad_arg=bad_arg):
                argv = ["duckduckgo-mcp-server"] + bad_arg
                with patch.object(sys, "argv", argv), \
                     patch("duckduckgo_mcp_server.server.mcp"):
                    with self.assertRaises(SystemExit):
                        duckduckgo_mcp_server.server.main()

    def test_main_http_uses_default_host_port(self):
        argv = ["duckduckgo-mcp-server", "--transport", "streamable-http"]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run") as mock_uvicorn_run:
            _setup_mock_mcp_for_http(mock_mcp)
            duckduckgo_mcp_server.server.main()
            self.assertEqual(mock_mcp.streamable_http_app.call_args.kwargs["host"], "127.0.0.1")
            self.assertEqual(mock_mcp.streamable_http_app.call_args.kwargs["streamable_http_path"], "/mcp")
            self.assertEqual(mock_mcp.sse_app.call_args.kwargs["sse_path"], "/sse")
            call_kwargs = mock_uvicorn_run.call_args.kwargs
            self.assertEqual(call_kwargs["host"], "127.0.0.1")
            self.assertEqual(call_kwargs["port"], 8000)


class TestTransportSecurity(unittest.TestCase):
    def test_build_returns_none_when_unset(self):
        # Nothing configured → keep the SDK's secure default (None).
        self.assertIsNone(_build_transport_security([], [], False))

    def test_build_allowlist_keeps_protection_on(self):
        ts = _build_transport_security(["ex.com:*"], ["http://ex.com:*"], False)
        self.assertTrue(ts.enable_dns_rebinding_protection)
        self.assertEqual(ts.allowed_hosts, ["ex.com:*"])
        self.assertEqual(ts.allowed_origins, ["http://ex.com:*"])

    def test_build_disable_turns_protection_off(self):
        ts = _build_transport_security([], [], True)
        self.assertIsNotNone(ts)
        self.assertFalse(ts.enable_dns_rebinding_protection)

    def test_main_applies_allowed_hosts(self):
        argv = [
            "duckduckgo-mcp-server", "--transport", "streamable-http",
            "--allowed-hosts", "ddg.example.com", "ddg.example.com:*",
        ]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run"):
            _setup_mock_mcp_for_http(mock_mcp)
            duckduckgo_mcp_server.server.main()
            ts = mock_mcp.streamable_http_app.call_args.kwargs["transport_security"]
            self.assertIs(mock_mcp.sse_app.call_args.kwargs["transport_security"], ts)
            self.assertTrue(ts.enable_dns_rebinding_protection)
            self.assertEqual(ts.allowed_hosts, ["ddg.example.com", "ddg.example.com:*"])

    def test_main_disable_dns_rebinding_protection(self):
        argv = [
            "duckduckgo-mcp-server", "--transport", "sse",
            "--disable-dns-rebinding-protection",
        ]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp, \
             patch("uvicorn.run"):
            _setup_mock_mcp_for_http(mock_mcp)
            duckduckgo_mcp_server.server.main()
            ts = mock_mcp.sse_app.call_args.kwargs["transport_security"]
            self.assertFalse(ts.enable_dns_rebinding_protection)


class TestSSLVerifyConfig(unittest.TestCase):
    def test_resolve_ssl_verify(self):
        # Default: verification on with the client's own trust store.
        self.assertIs(_resolve_ssl_verify(""), True)
        # A CA bundle path is passed through as the verify value.
        self.assertEqual(_resolve_ssl_verify("/etc/proxy-ca.pem"), "/etc/proxy-ca.pem")
        # Disabling verification wins over a CA bundle.
        self.assertIs(_resolve_ssl_verify("/etc/proxy-ca.pem", verify_enabled=False), False)
        self.assertIs(_resolve_ssl_verify("", verify_enabled=False), False)

    def test_defaults_to_verified(self):
        self.assertIs(DuckDuckGoSearcher().ssl_verify, True)
        self.assertIs(WebContentFetcher().ssl_verify, True)

    def test_searcher_passes_verify_to_httpx_client(self):
        searcher = DuckDuckGoSearcher(backend="httpx", ssl_verify="/etc/proxy-ca.pem")
        mock_resp = _mock_post_response("<html><body></body></html>")
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client) as mock_cls:
            asyncio.run(searcher.search("test", DummyCtx()))

        self.assertEqual(mock_cls.call_args.kwargs.get("verify"), "/etc/proxy-ca.pem")

    def test_fetcher_passes_verify_to_httpx_client(self):
        fetcher = WebContentFetcher(allow_private_urls=True, ssl_verify=False)
        mock_resp = MagicMock()
        mock_resp.text = "<html><body><p>ok</p></body></html>"
        mock_resp.status_code = 200
        mock_resp.headers = {}
        mock_resp.raise_for_status = MagicMock()
        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client) as mock_cls:
            asyncio.run(fetcher.fetch_and_parse("https://example.com", DummyCtx()))

        self.assertIs(mock_cls.call_args.kwargs.get("verify"), False)

    def test_main_parses_ca_certs_flag(self):
        with tempfile.NamedTemporaryFile(suffix=".pem") as ca_file:
            argv = ["duckduckgo-mcp-server", "--ca-certs", ca_file.name]
            with patch.object(sys, "argv", argv), \
                 patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
                duckduckgo_mcp_server.server.main()
                mock_mcp.run.assert_called_once()
            self.assertEqual(duckduckgo_mcp_server.server.searcher.ssl_verify, ca_file.name)

    def test_main_parses_no_ssl_verify_flag(self):
        argv = ["duckduckgo-mcp-server", "--no-ssl-verify"]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp") as mock_mcp:
            duckduckgo_mcp_server.server.main()
            mock_mcp.run.assert_called_once()
        self.assertIs(duckduckgo_mcp_server.server.searcher.ssl_verify, False)

    def test_main_rejects_missing_ca_certs_path(self):
        argv = ["duckduckgo-mcp-server", "--ca-certs", "/nonexistent/ca-bundle.pem"]
        with patch.object(sys, "argv", argv), \
             patch("duckduckgo_mcp_server.server.mcp"):
            with self.assertRaises(SystemExit):
                duckduckgo_mcp_server.server.main()


class TestConfiguration(unittest.TestCase):
    def test_safe_search_enum_values(self):
        self.assertEqual(SafeSearchMode.STRICT.value, "1")
        self.assertEqual(SafeSearchMode.MODERATE.value, "-1")
        self.assertEqual(SafeSearchMode.OFF.value, "-2")

    def test_searcher_passes_safe_search_to_request(self):
        searcher = DuckDuckGoSearcher(backend="httpx", safe_search=SafeSearchMode.STRICT)
        ctx = DummyCtx()

        mock_resp = _mock_post_response("<html><body></body></html>")
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client):
            asyncio.run(searcher.search("test", ctx))

        call_kwargs = mock_client.post.call_args
        post_data = call_kwargs.kwargs.get("data") or call_kwargs[1].get("data")
        self.assertEqual(post_data["kp"], "1")

    def test_searcher_passes_region_to_request(self):
        searcher = DuckDuckGoSearcher(backend="httpx", default_region="us-en")
        ctx = DummyCtx()

        mock_resp = _mock_post_response("<html><body></body></html>")
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)

        with patch("httpx.AsyncClient", return_value=mock_client):
            asyncio.run(searcher.search("test", ctx))

        call_kwargs = mock_client.post.call_args
        post_data = call_kwargs.kwargs.get("data") or call_kwargs[1].get("data")
        self.assertEqual(post_data["kl"], "us-en")
