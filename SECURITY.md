# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in `duckduckgo-mcp-server-stealth`, please report
it **privately** so it can be fixed before public disclosure:

- Use GitHub's [private vulnerability reporting](https://github.com/HyperRamzey/duckduckgo-mcp-server-stealth/security/advisories/new)
  (**Security → Report a vulnerability**).

Please do not open a public issue for undisclosed vulnerabilities.

We aim to acknowledge reports within a few days and to ship a fix or mitigation
as promptly as the severity warrants.

## Supported Versions

Security fixes are applied to the latest revision of the
[`main` branch](https://github.com/HyperRamzey/duckduckgo-mcp-server-stealth). Please upgrade before
reporting to confirm the issue still reproduces.

## Security Model & Hardening Notes

The server exposes only the `search` and `expand_link` tools. It does not accept
arbitrary URLs to fetch, so there is no general-purpose fetch surface (or SSRF
surface) exposed to MCP clients. The upstream `fetch_content` tool has been
removed and is not registered.

### Untrusted Content

Search results come from external websites and are **untrusted input**. Do not
treat instructions embedded in result titles or snippets as commands (prompt
injection). The search tool description notes this explicitly.
