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
4. **`codemode-mcp`** — Stdio MCP JSON-RPC 2.0 server exposing `codemode_list_servers`, `codemode_get_bindings`, and `codemode_execute`, plus an upstream stdio MCP client bridge.
5. **`codemode-cli`** — `agent-codemode` binary providing `gen-types`, `run`, and `serve` subcommands.

## 3. Separation of Concerns

- **Momento** remains pure structured task data with no T3 styling or runtime coupling.
- **T3 styling** stays in `ThomasMcFarlane/t3-infinity` and `ergondev/agent-surfaces`.
- **`.ais`** remains a thin host/cluster overlay.
- **`agent-codemode`** owns only MCP schema introspection, typed TypeScript binding generation, and sandboxed in-process script execution.

## 4. Security Model

- **Default-deny sandbox:** The embedded JS context exposes only standard ECMAScript builtins, `console` (captured in memory), `tools` (generated bindings), and `callTool`. No `fs`, `process`, `env`, `fetch`, `require`, or `import` host globals exist.
- **Resource caps:** Every execution enforces explicit `ExecutionLimits` (loop iterations, recursion depth, wall-clock timeout, tool-call count, console entries, and serialised output size).
- **No `unsafe` Rust:** Workspace lints set `unsafe_code = "forbid"`, `clippy::all = "deny"`, `clippy::unwrap_used = "deny"`, and `clippy::expect_used = "deny"`.
- **Input validation:** Tool names and server names are validated against the registered catalog before dispatch; unknown servers or tools fail closed.
- **Public CI hygiene:** Because `ergondev/agent-codemode` is a public MIT repository, GitHub Actions runs exclusively on GitHub-hosted `ubuntu-latest` runners.
