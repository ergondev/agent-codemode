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
import json, os, sys, time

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
                    "tools": [
                        {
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
                        },
                        {
                            "name": "ping_collision",
                            "description": "Sends a server-initiated ping reusing the request id before replying",
                            "inputSchema": {"type": "object", "properties": {}}
                        },
                        {
                            "name": "bad_error",
                            "description": "Returns a malformed non-object JSON-RPC error",
                            "inputSchema": {"type": "object", "properties": {}}
                        },
                        {
                            "name": "read_env",
                            "description": "Reads an environment variable",
                            "inputSchema": {
                                "type": "object",
                                "required": ["key"],
                                "properties": {"key": {"type": "string"}}
                            }
                        }
                    ]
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
        elif name == "ping_collision":
            # Server-initiated ping reusing the client's request ID
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req_id, "method": "ping"}) + "\n")
            sys.stdout.flush()
            # Read the client's ping response before sending the real tool reply
            _ping_reply = sys.stdin.readline()
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "structuredContent": {"ok": "real-reply"},
                    "isError": False
                }
            }
        elif name == "bad_error":
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": "permission denied"
            }
        elif name == "read_env":
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "structuredContent": {"value": os.environ.get(args["key"])},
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
        inherit_env: false,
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
    assert_eq!(catalog.servers[0].tools.len(), 5);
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
fn hung_upstream_tool_call_respects_deadline_and_recovers_on_next_call() {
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
    let runtime = CodemodeRuntime::new(catalog.clone(), Arc::clone(&dispatcher), limits)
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

    // H2 regression: a subsequent call on the same dispatcher must recover by respawning.
    let runtime2 = CodemodeRuntime::new(catalog, dispatcher, ExecutionLimits::default())
        .ok()
        .unwrap_or_else(|| unreachable!());
    let recovered = runtime2
        .execute(r#"return await tools.slowSrv.slowEcho({ text: "back-online" });"#)
        .ok()
        .unwrap_or_else(|| unreachable!());
    assert_eq!(recovered.value, json!({ "echo": "back-online" }));
}

#[test]
fn non_reading_upstream_with_large_argument_respects_write_deadline() {
    let script = r#"
import json, sys, time
for raw in sys.stdin:
    msg = json.loads(raw)
    if "id" not in msg:
        continue
    m = msg.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}}}
    elif m == "tools/list":
        resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"tools": [{"name": "sink", "inputSchema": {"type": "object", "properties": {"blob": {"type": "string"}}}}]}}
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
        # Stop reading stdin after tools/list to simulate a wedged upstream pipe.
        time.sleep(10)
        break
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;
    let mut servers = BTreeMap::new();
    servers.insert(
        "wedged".to_owned(),
        UpstreamServerConfig {
            command: "python3".to_owned(),
            args: vec!["-u".to_owned(), "-c".to_owned(), script.to_owned()],
            env: BTreeMap::new(),
            cwd: None,
            description: None,
            timeout_ms: Some(5_000),
            inherit_env: false,
        },
    );
    let cfg = UpstreamConfig { servers };
    let (dispatcher, catalog) = UpstreamMcpDispatcher::connect_all(&cfg)
        .ok()
        .unwrap_or_else(|| unreachable!());
    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(dispatcher);
    let limits = ExecutionLimits {
        max_wall_time_ms: 350,
        ..ExecutionLimits::default()
    };
    let runtime = CodemodeRuntime::new(catalog, dispatcher, limits)
        .ok()
        .unwrap_or_else(|| unreachable!());

    // 256 KiB argument exceeds typical 64 KiB OS pipe buffer.
    let started = Instant::now();
    let err = runtime
        .execute(r#"let s = "a"; for (let i = 0; i < 18; i++) s = s + s; return await tools.wedged.sink({ blob: s });"#)
        .err();
    let elapsed_ms = started.elapsed().as_millis();
    assert!(
        elapsed_ms < 2_000,
        "expected wedged pipe write to respect 350ms deadline, took {elapsed_ms}ms"
    );
    assert!(err.is_some(), "expected timeout error on wedged pipe write");
}

#[test]
fn server_ping_id_collision_and_malformed_error_are_handled_strictly() {
    let mut servers = BTreeMap::new();
    servers.insert(
        "proto-srv".to_owned(),
        mock_server_config("single", Some(5_000)),
    );
    let cfg = UpstreamConfig { servers };
    let (dispatcher, catalog) = UpstreamMcpDispatcher::connect_all(&cfg)
        .ok()
        .unwrap_or_else(|| unreachable!());
    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(dispatcher);

    // M2a: server-initiated ping reusing request ID is answered and does not spoof the tool result.
    let runtime = CodemodeRuntime::new(
        catalog.clone(),
        Arc::clone(&dispatcher),
        ExecutionLimits::default(),
    )
    .ok()
    .unwrap_or_else(|| unreachable!());
    let out = runtime
        .execute(r#"return await tools.protoSrv.pingCollision({});"#)
        .ok()
        .unwrap_or_else(|| unreachable!());
    assert_eq!(out.value, json!({ "ok": "real-reply" }));

    // M2b: malformed non-object JSON-RPC error is rejected instead of returning null success.
    let runtime2 = CodemodeRuntime::new(catalog, dispatcher, ExecutionLimits::default())
        .ok()
        .unwrap_or_else(|| unreachable!());
    let err = runtime2
        .execute(r#"return await tools.protoSrv.badError({});"#)
        .err();
    assert!(
        err.is_some(),
        "expected protocol error for non-object JSON-RPC error"
    );
}

#[test]
fn upstream_hides_unlisted_parent_env_by_default_and_passes_explicit_env() {
    let mut cfg_srv = mock_server_config("single", Some(5_000));
    cfg_srv
        .env
        .insert("EXPLICIT_TEST_VAR".to_owned(), "allowed-value".to_owned());

    let mut servers = BTreeMap::new();
    servers.insert("env-srv".to_owned(), cfg_srv);
    let cfg = UpstreamConfig { servers };
    let (dispatcher, catalog) = UpstreamMcpDispatcher::connect_all(&cfg)
        .ok()
        .unwrap_or_else(|| unreachable!());
    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(dispatcher);
    let runtime = CodemodeRuntime::new(catalog, dispatcher, ExecutionLimits::default())
        .ok()
        .unwrap_or_else(|| unreachable!());

    // CARGO_TARGET_DIR or RUSTUP_HOME etc. are not in DEFAULT_SAFE_ENV_KEYS,
    // while EXPLICIT_TEST_VAR is explicitly passed via cfg.env.
    let out = runtime
        .execute(
            r#"
            const explicit = await tools.envSrv.readEnv({ key: "EXPLICIT_TEST_VAR" });
            const hidden = await tools.envSrv.readEnv({ key: "CARGO_PKG_NAME" });
            return { explicit: explicit.value, hidden: hidden.value };
            "#,
        )
        .ok()
        .unwrap_or_else(|| unreachable!());
    assert_eq!(
        out.value,
        json!({ "explicit": "allowed-value", "hidden": null })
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
            inherit_env: false,
        },
    );
    let cfg = UpstreamConfig { servers };
    let err = UpstreamMcpDispatcher::connect_all(&cfg).err();
    assert!(matches!(err, Some(UpstreamError::Spawn { .. })));
}

#[cfg(unix)]
#[test]
fn wrapped_upstream_process_group_is_reaped_on_repeated_timeouts() {
    let dir =
        std::env::temp_dir().join(format!("agent-codemode-pgroup-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let pid_file = dir.join("child_pids.txt");
    let _ = std::fs::remove_file(&pid_file);

    let py_server = r#"
import json, os, sys, time

pid_path = sys.argv[1]
with open(pid_path, "a") as f:
    f.write(f"{os.getpid()}\n")
    f.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    if "id" not in msg:
        continue
    req_id = msg["id"]
    m = msg.get("method")
    if m == "initialize":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}}}
    elif m == "tools/list":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"tools": [{"name": "hang", "inputSchema": {"type": "object", "properties": {}}}]}}
    elif m == "tools/call":
        time.sleep(30)
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"structuredContent": {"ok": True}, "isError": False}}
    else:
        resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "unknown"}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

    // Wrap python3 in `sh -c` without `exec` so sh spawns a child process in the same process group.
    let shell_cmd = r#"python3 -u -c "$PY_SRV" "$PID_FILE"; status=$?; exit $status"#;
    let mut env = BTreeMap::new();
    env.insert("PY_SRV".to_owned(), py_server.to_owned());
    env.insert(
        "PID_FILE".to_owned(),
        pid_file.to_string_lossy().into_owned(),
    );

    let mut servers = BTreeMap::new();
    servers.insert(
        "wrapped".to_owned(),
        UpstreamServerConfig {
            command: "sh".to_owned(),
            args: vec!["-c".to_owned(), shell_cmd.to_owned()],
            env,
            cwd: None,
            description: None,
            timeout_ms: Some(5_000),
            inherit_env: false,
        },
    );
    let cfg = UpstreamConfig { servers };
    let (dispatcher, catalog) = UpstreamMcpDispatcher::connect_all(&cfg)
        .ok()
        .unwrap_or_else(|| unreachable!());
    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(dispatcher);

    // Trigger 3 consecutive timeouts (each kills and respawns on the next call).
    for _ in 0..3 {
        let limits = ExecutionLimits {
            max_wall_time_ms: 200,
            ..ExecutionLimits::default()
        };
        let rt = CodemodeRuntime::new(catalog.clone(), Arc::clone(&dispatcher), limits)
            .ok()
            .unwrap_or_else(|| unreachable!());
        let err = rt.execute("return await tools.wrapped.hang({});").err();
        assert!(err.is_some(), "expected wrapped upstream call to time out");
    }
    drop(dispatcher);

    // Give the OS a moment to reap SIGKILLed grandchildren.
    std::thread::sleep(std::time::Duration::from_millis(100));

    let pid_text = std::fs::read_to_string(&pid_file).unwrap_or_default();
    let _ = std::fs::remove_file(&pid_file);
    let pids: Vec<i32> = pid_text
        .lines()
        .filter_map(|l| l.trim().parse::<i32>().ok())
        .collect();
    assert!(
        pids.len() >= 3,
        "expected at least 3 spawned wrapped server PIDs, got {pids:?}"
    );
    for pid in pids {
        let alive = std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(
            !alive,
            "orphaned wrapped upstream child PID {pid} is still alive after process-group kill"
        );
    }
}
