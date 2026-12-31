<p align="center">
  <img src="./favicon.svg" alt="agent-codemode icon" width="96" height="96" />
</p>

# agent-codemode

Rust Code Mode runtime and typed TypeScript MCP binding generator for the [Agent Foundry](https://github.com/ergondev/agent-foundry) ecosystem.

## Overview

`agent-codemode` implements the Cloudflare Code Mode pattern in pure Rust:

1. **Introspect MCP tool schemas** (`codemode-schema`) from one or more MCP servers (`t3-code`, `momento`, `ais-mcp`, and custom servers).
2. **Generate deterministic TypeScript declarations** (`codemode-tsgen`) with JSDoc comments, strict input/output types, and typed `tools.<server>.<tool>(args)` namespaces.
3. **Execute agent-authored TypeScript/JavaScript snippets in-process** (`codemode-runtime`) inside a sandboxed pure-Rust JavaScript engine (`boa_engine` + `oxc` TypeScript type stripping) with zero filesystem, network, process, or environment access.
4. **Expose Code Mode over MCP or CLI** (`codemode-mcp`, `codemode-cli`), turning 15 to 20 sequential MCP round-trips into one typed, bounded execution call.

## Workspace Crates

| Crate | Purpose |
| --- | --- |
| `crates/codemode-schema` | MCP server/tool catalog model, JSON Schema containers, validation, and deterministic identifier normalisation. |
| `crates/codemode-tsgen` | Deterministic JSON Schema to TypeScript `.d.ts` declaration generator. |
| `crates/codemode-runtime` | In-process TypeScript type stripper (`oxc`) and sandboxed JS execution engine (`boa_engine`) with `ToolDispatcher` host bridge and resource budgets. |
| `crates/codemode-mcp` | Stdio MCP JSON-RPC 2.0 server (`codemode_list_servers`, `codemode_get_bindings`, `codemode_execute`) and live stdio upstream MCP client bridge (`StdioMcpClient`, `UpstreamMcpDispatcher`). |
| `crates/codemode-cli` | `agent-codemode` CLI binary (`introspect`, `gen-types`, `run`, `serve`). |

## Security Model

- Default-deny sandbox: `IdleModuleLoader` blocks `import()` of host files, and no `fs`, `process`, `env`, `fetch`, or `require` globals exist.
- Process-isolated execution: `run` and `serve` execute each snippet in a fresh, killable child worker (`__worker`) with cleared environment, Unix `RLIMIT_AS` memory cap, and hard wall-clock deadline.
- Strict resource caps per execution: pre-parse source size and nesting limits, loop iteration cap, recursion depth cap, wall-clock timeout, maximum tool-call count, console entry and byte caps, cycle-safe JSON serialisation, and total output byte limit.
- Workspace-wide `unsafe_code = "forbid"`, `clippy::all = "deny"`, `clippy::unwrap_used = "deny"`, and `clippy::expect_used = "deny"`.

See [docs/adr/0001-architecture.md](docs/adr/0001-architecture.md) for the full architecture record.

## Quick Start

```bash
# Run workspace checks and tests
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Introspect live stdio MCP servers into a catalog JSON file
cargo run -p codemode-cli -- introspect --config servers.json --out catalog.json

# Generate TypeScript bindings from a static catalog or live MCP config
cargo run -p codemode-cli -- gen-types --catalog catalog.json
cargo run -p codemode-cli -- gen-types --config servers.json

# Execute a TypeScript snippet against fixtures or live upstream MCP servers
cargo run -p codemode-cli -- run --catalog catalog.json --fixtures fixtures.json --code 'return await tools.demo.ping({});'
cargo run -p codemode-cli -- run --config servers.json --code 'return await tools.demo.ping({});'

# Start the stdio MCP server backed by fixtures or live upstream MCP servers
cargo run -p codemode-cli -- serve --catalog catalog.json
cargo run -p codemode-cli -- serve --config servers.json
```

## License

MIT
