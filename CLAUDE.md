# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Model Context Protocol (MCP) server providing DuckDuckGo web search. Built with Python on the MCP Python SDK's `MCPServer` (formerly FastMCP). This is the stealth fork (`duckduckgo-mcp-server-stealth`), which adds a browser search backend (scrapling `StealthyFetcher`) as the default and tracks upstream `nickclyde/duckduckgo-mcp-server`.

## Commands

```bash
# Install dependencies
uv sync

# Run the server
uv run duckduckgo-mcp-server

# Run with MCP Inspector (for interactive testing)
mcp dev src/duckduckgo_mcp_server/server.py

# Run all tests (unit + e2e)
uv run python -m pytest src/duckduckgo_mcp_server/ -v

# Run only unit tests
uv run python -m pytest src/duckduckgo_mcp_server/test_server.py -v

# Run only e2e MCP protocol tests
uv run python -m pytest src/duckduckgo_mcp_server/test_e2e.py -v

# Run a single test
uv run python -m pytest src/duckduckgo_mcp_server/test_server.py::TestRateLimiter::test_acquire_removes_expired_entries

# Build package
uv build

# Lint (ruff) — matches the CI `quality` job
uv run ruff check .

# Audit dependencies for known vulnerabilities (informational)
uv run --with pip-audit pip-audit --desc
```

## Architecture

Single-module server in `src/duckduckgo_mcp_server/server.py` with these main classes:

- **`DuckDuckGoSearcher`** — Scrapes DuckDuckGo's HTML endpoint (`html.duckduckgo.com/html`) via POST requests. Parses results with BeautifulSoup. Handles SafeSearch (`kp` param) and region (`kl` param) configuration.
- **`RateLimiter`** — Sliding-window limiter (default). `TokenBucketLimiter` is the optional burst-then-smooth strategy. HTTP 429 honors `Retry-After` and retries once.
- **`LinkRegistry`** — In-memory LRU map behind `ref://<id>` tokens (issue #43). Search output replaces URLs longer than `DDG_REF_URL_THRESHOLD` with tokens; `expand_link` returns the original. Shared module-level instance `links`.

Two MCP tools are exposed: `search` and `expand_link`. The upstream `fetch_content` tool is intentionally not registered; the `WebContentFetcher` class and its helpers remain internal and are unreachable from MCP.

## Configuration

Environment variables read at startup (not per-request):
- `DDG_SAFE_SEARCH`: `STRICT` | `MODERATE` (default) | `OFF`
- `DDG_REGION`: Region code like `us-en`, `cn-zh`, `jp-ja`, `wt-wt`
- `DDG_SEARCH_BACKEND`: `browser` (default) | `auto` | `httpx` | `curl` — backend for the search tool. `browser` drives a real stealth Chromium via scrapling's `StealthyFetcher` (core dependency; most reliable against DuckDuckGo bot detection). `auto` falls back to curl_cffi Chrome TLS impersonation when DuckDuckGo returns a fingerprint block (HTTP 202/403); `curl`/fallback need the `[curl]` extra. Also settable via `--search-backend`.
- `DDG_BROWSERS_PATH`: persistent directory where Patchright's Chromium binary is stored. Defaults to `PLAYWRIGHT_BROWSERS_PATH` if set, otherwise `$XDG_DATA_HOME/duckduckgo-mcp-server/browsers` (`~/.local/share/duckduckgo-mcp-server/browsers` on Linux) — kept outside `~/.cache/ms-playwright` so cache cleaners and other Playwright installs' browser GC cannot delete it.
- `DDG_BROWSER_AUTO_INSTALL`: `1` (default) | `0` — automatically install Patchright Chromium (`--no-shell`, `PLAYWRIGHT_SKIP_BROWSER_GC=1`) into `DDG_BROWSERS_PATH` at HTTP startup or when a launch fails with a missing/incomplete executable; prunes obsolete `chromium-*` revisions inside the default data dir after a verified upgrade.
- `DDG_BROWSER_INSTALL_TIMEOUT_S`: timeout in seconds for automatic browser download/install (default `300`, min `10`).
- `DDG_BROWSER_PROFILE_DIR`: persistent Chromium profile directory (default `$XDG_STATE_HOME/duckduckgo-mcp-server/browser-profile`). Stale `SingletonLock` symlinks left after a crash/SIGKILL on Linux are cleaned automatically before launch.
- `DDG_BROWSER_EXECUTABLE_PATH`: optional path to an explicit Chromium-compatible binary (passed to scrapling via `SCRAPLING_EXECUTABLE_PATH`; disables managed auto-install).
- `DDG_ALLOWED_HOSTS` / `DDG_ALLOWED_ORIGINS`: comma-separated Host/Origin allow-lists for the HTTP transports (DNS-rebinding protection). Needed behind a reverse proxy / in Docker to avoid `421 Misdirected Request`. Also `--allowed-hosts` / `--allowed-origins`, or `--disable-dns-rebinding-protection` (`DDG_DISABLE_DNS_REBINDING_PROTECTION`).
- `DDG_CA_CERTS`: path to a PEM CA bundle for verifying TLS on outbound requests (needed behind TLS-intercepting proxies — httpx no longer reads `SSL_CERT_FILE`). `DDG_SSL_VERIFY=0` disables verification entirely (discouraged). Also `--ca-certs` / `--no-ssl-verify`. Applies to both search client sites (httpx + curl_cffi).
- `DDG_RATE_LIMIT_STRATEGY`: `sliding` (default) or `token_bucket`. Also `--rate-limit-strategy`.
- `DDG_SEARCH_RPM`: search rate-limit cap (default 30). Also `--search-rpm`.
- `DDG_REF_URL_THRESHOLD`: result URLs longer than this are shown as `ref://` tokens (default 120, `0` disables). Also `--ref-url-threshold`.

## Testing

- **Unit tests** (`test_server.py`): `unittest` suite with `unittest.mock.patch` covering rate limiting, search parsing, persistent browser lifecycle/self-healing, and configuration.
- **E2E tests** (`test_e2e.py`): `pytest-asyncio` tests using the MCP SDK's in-memory `mcp.client.Client(server)` for MCP client/server testing.
- **CI**: GitHub Actions (`.github/workflows/test.yml`) runs a `test` job (pytest on Python 3.10–3.14) and a `quality` job (`ruff check` — blocking — plus a non-blocking `pip-audit` dependency scan), all using `astral-sh/setup-uv`.

## Key Dependencies

- `mcp[cli]>=2.1.1,<3` (`MCPServer` API; v1's `mcp.server.fastmcp` no longer exists)
- `httpx>=0.28.1` + `httpcore>=1.0.8` (async HTTP client; httpcore 1.0.8+ required for Python 3.14)
- `beautifulsoup4` (HTML parsing)
- Dev: `pytest`, `pytest-asyncio`, `anyio`
- Build system: `hatchling`
- Package manager: `uv`
- Python: `>=3.10`, tested through `3.14`
