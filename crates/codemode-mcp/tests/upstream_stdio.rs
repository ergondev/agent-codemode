use codemode_mcp::upstream::{
    UpstreamConfig, UpstreamError, UpstreamMcpDispatcher, UpstreamServerConfig,
};
use codemode_runtime::{CodemodeRuntime, ExecutionLimits, RuntimeError, ToolDispatcher};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

fn mock_server_config(mode: &str, timeout_ms: Option<u64>) -> UpstreamServerConfig {
    let script = r#"
import json, sys, time

mode = sys.argv[1]

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    if "id" not in msg:
        continue
    req_id = msg["id"]
    method = msg.get("method", "")

    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mock-mcp", "version": "0.1.0"}
            }
        }
    elif method == "tools/list":
        cursor = (msg.get("params") or {}).get("cursor")
        if mode == "paginated" and cursor is None:
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [{
                        "name": "add",
                        "description": "Add two integers",
                        "inputSchema": {
                            "type": "object",
                            "required": ["a", "b"],
                            "properties": {
                                "a": {"type": "integer"},
                                "b": {"type": "integer"}
                            },
                            "additionalProperties": False
                        }
                    }],
                    "nextCursor": "page-2"
                }
            }
        else:
            # Emit a server notification before replying to verify notification skipping.
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/progress", "params": {"step": 1}}) + "\n")
            sys.stdout.flush()
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [{
                        "name": "slow_echo",
                        "description": "Echo text with optional delay",
                        "inputSchema": {
                            "type": "object",
                            "required": ["text"],
                            "properties": {
                                "text": {"type": "string"},
                                "delayMs": {"type": "integer"}
                            },
                            "additionalProperties": False
                        }
                    }]
                }
            }
    elif method == "tools/call":
        params = msg.get("params") or {}
        name = params.get("name")
        args = params.get("arguments") or {}
        if name == "add":
            total = int(args["a"]) + int(args["b"])
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps({"sum": total})}],
                    "structuredContent": {"sum": total},
                    "isError": False
                }
            }
        elif name == "slow_echo":
            delay_ms = int(args.get("delayMs", 0))
            if delay_ms > 0:
                time.sleep(delay_ms / 1000.0)
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps({"echo": args["text"]})}],
                    "isError": False
                }
            }
        else:
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32602, "message": f"unknown tool {name}"}
            }
    else:
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"unknown method {method}"}
        }

    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

    UpstreamServerConfig {
        command: "python3".to_owned(),
        args: vec![
            "-u".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            mode.to_owned(),
        ],
        env: BTreeMap::new(),
        cwd: None,
        description: Some("Mock stdio MCP server".to_owned()),
        timeout_ms,
        inherit_env: true,
    }
}

#[test]
fn live_stdio_upstream_introspects_paginated_tools_and_executes_snippet() {
    let mut servers = BTreeMap::new();
    servers.insert(
        "math-srv".to_owned(),
        mock_server_config("paginated", Some(5_000)),
    );
    let cfg = UpstreamConfig { servers };

    let (dispatcher, catalog) = UpstreamMcpDispatcher::connect_all(&cfg)
        .ok()
        .unwrap_or_else(|| unreachable!());

    assert_eq!(dispatcher.server_count(), 1);
    assert_eq!(catalog.servers.len(), 1);
    assert_eq!(catalog.servers[0].tools.len(), 2);
    assert!(catalog.find_tool("math-srv", "add").is_some());
    assert!(catalog.find_tool("math-srv", "slow_echo").is_some());

    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(dispatcher);
    let runtime = CodemodeRuntime::new(catalog, dispatcher, ExecutionLimits::default())
        .ok()
        .unwrap_or_else(|| unreachable!());

    let output = runtime
        .execute(
            r#"
            const r1 = await tools.mathSrv.add({ a: 19, b: 23 });
            const r2 = await tools.mathSrv.slowEcho({ text: `sum=${r1.sum}` });
            return { sum: r1.sum, echo: r2.echo };
            "#,
        )
        .ok()
        .unwrap_or_else(|| unreachable!());

    assert_eq!(output.value, json!({ "sum": 42, "echo": "sum=42" }));
    assert_eq!(output.tool_calls, 2);
}

#[test]
fn hung_upstream_tool_call_respects_sandbox_deadline() {
    let mut servers = BTreeMap::new();
    servers.insert(
        "slow-srv".to_owned(),
        mock_server_config("single", Some(5_000)),
    );
    let cfg = UpstreamConfig { servers };

    let (dispatcher, catalog) = UpstreamMcpDispatcher::connect_all(&cfg)
        .ok()
        .unwrap_or_else(|| unreachable!());

    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(dispatcher);
    let limits = ExecutionLimits {
        max_wall_time_ms: 250,
        ..ExecutionLimits::default()
    };
    let runtime = CodemodeRuntime::new(catalog, dispatcher, limits)
        .ok()
        .unwrap_or_else(|| unreachable!());

    let started = Instant::now();
    let err = runtime
        .execute(r#"return await tools.slowSrv.slowEcho({ text: "hang", delayMs: 5000 });"#)
        .err();

    let elapsed_ms = started.elapsed().as_millis();
    assert!(
        elapsed_ms < 2_000,
        "expected hung upstream call to abort near 250ms, took {elapsed_ms}ms"
    );
    assert!(
        matches!(
            err,
            Some(RuntimeError::Timeout { .. }) | Some(RuntimeError::Script(_))
        ),
        "unexpected error: {err:?}"
    );
}

#[test]
fn invalid_upstream_command_returns_spawn_error() {
    let mut servers = BTreeMap::new();
    servers.insert(
        "missing".to_owned(),
        UpstreamServerConfig {
            command: "/nonexistent/agent-codemode-missing-mcp-binary".to_owned(),
            args: vec![],
            env: BTreeMap::new(),
            cwd: None,
            description: None,
            timeout_ms: Some(1_000),
            inherit_env: true,
        },
    );
    let cfg = UpstreamConfig { servers };
    let err = UpstreamMcpDispatcher::connect_all(&cfg).err();
    assert!(matches!(err, Some(UpstreamError::Spawn { .. })));
}
