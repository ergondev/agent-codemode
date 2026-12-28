# ADR-0001: Agent Codemode Architecture and Sandbox Security Model

- **Status:** Accepted
- **Date:** 2026-12-27
- **Repository:** `ergondev/agent-codemode`
- **Ecosystem:** Agent Foundry (`ergondev/agent-foundry`, `ergondev/agent-surfaces`)

## 1. Context

AI agents and orchestrators routinely call 15 to 20 MCP tools sequentially to gather state, join records across servers, filter lists, and compute summaries. Each sequential round-trip inflates model context, spills large JSON payloads to disk, and forces ad-hoc shell or Python scripts outside typed tool contracts.

Cloudflare Code Mode solves this pattern by generating typed TypeScript bindings for MCP servers and letting an agent submit a single TypeScript/JavaScript snippet that executes inside a sandboxed runtime, invoking MCP tools through host bindings and returning only the distilled result.

## 2. Decision

Build `ergondev/agent-codemode` as a pure-Rust multi-crate workspace with zero external runtime dependencies (no Node.js, Deno, or Docker required at runtime):

1. **`codemode-schema`** — Canonical data model for MCP server catalogs, tool input/output JSON Schemas, invocation requests/responses, and deterministic identifier normalisation.
2. **`codemode-tsgen`** — Deterministic JSON Schema to TypeScript `.d.ts` generator. Emits strict interfaces, JSDoc descriptions, and typed `tools.<server>.<tool>(args)` namespace declarations that agents can read directly.
3. **`codemode-runtime`** — Sandboxed in-process TypeScript/JavaScript execution engine:
   - Strips TypeScript type annotations in-process before execution so agents can write idiomatic typed TypeScript or plain JavaScript.
   - Runs code inside an embedded pure-Rust JavaScript engine (`boa_engine`) with no filesystem, network, process, or environment bindings.
   - Enforces deterministic execution limits: wall-clock timeout, loop iteration cap, recursion depth cap, maximum tool calls per run, maximum console entries, and maximum output byte size.
   - Bridges `tools.<server>.<tool>(args)` and `callTool(server, tool, args)` through a pluggable Rust `ToolDispatcher` trait so callers can wire upstream MCP servers, policy guards (`agent-guard`), or deterministic test doubles.
4. **`codemode-mcp`** — Stdio MCP JSON-RPC 2.0 server exposing `codemode_list_servers`, `codemode_get_bindings`, and `codemode_execute`, plus a live stdio upstream MCP client bridge (`StdioMcpClient`, `UpstreamMcpDispatcher`) supporting `initialize`, paginated `tools/list` introspection, and `tools/call` forwarding with per-call wall-clock deadlines.
5. **`codemode-cli`** — `agent-codemode` binary providing `introspect`, `gen-types`, `run`, and `serve` subcommands against either static catalogs/fixtures or live `--config` upstream MCP servers.

## 3. Separation of Concerns

- **Momento** remains pure structured task data with no T3 styling or runtime coupling.
- **T3 styling** stays in `ThomasMcFarlane/t3-infinity` and `ergondev/agent-surfaces`.
- **Host/cluster configuration** remains a thin external overlay outside this crate.
- **`agent-codemode`** owns only MCP schema introspection, typed TypeScript binding generation, and sandboxed in-process script execution.

## 4. Security Model

- **Default-deny sandbox:** The embedded JS context uses `IdleModuleLoader` (blocking `import()` of host files) and exposes only standard ECMAScript builtins, `console` (bounded in memory), `tools` (generated bindings), and `callTool`. No `fs`, `process`, `env`, `fetch`, or `require` host globals exist.
- **Process isolation and hard resource caps:** CLI `run` and `serve` execute every snippet inside a killable child process (`__worker`) with cleared environment, `RLIMIT_AS` memory cap on Unix, and hard wall-clock kill. Pre-parse source size/nesting checks and a cycle-safe, budget-checked JSON converter protect against parser or serialisation crashes.
- **No `unsafe` Rust:** Workspace lints set `unsafe_code = "forbid"`, `clippy::all = "deny"`, `clippy::unwrap_used = "deny"`, and `clippy::expect_used = "deny"`.
- **Input validation:** Tool names and server names are validated against the registered catalog before dispatch; unknown servers or tools fail closed.
- **Public CI hygiene:** Because `ergondev/agent-codemode` is a public MIT repository, GitHub Actions runs exclusively on GitHub-hosted `ubuntu-latest` runners.
