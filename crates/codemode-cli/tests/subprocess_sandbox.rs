use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_agent-codemode")
}

fn temp_catalog_path() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("agent-codemode-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("catalog.json");
    let catalog = json!({
        "servers": [{
            "name": "demo",
            "description": "Demo server",
            "tools": [{
                "name": "ping",
                "description": "Returns pong",
                "inputSchema": { "type": "object", "properties": {} }
            }]
        }]
    });
    std::fs::write(&path, catalog.to_string()).ok();
    path
}

#[test]
fn serve_isolates_timeouts_memory_bombs_and_stays_alive() {
    let catalog_path = temp_catalog_path();
    let mut child = Command::new(bin_path())
        .args([
            "serve",
            "--catalog",
            catalog_path.to_str().unwrap_or_default(),
            "--timeout-ms",
            "400",
            "--max-memory-mib",
            "512",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()
        .unwrap_or_else(|| unreachable!());

    let mut stdin = child.stdin.take().unwrap_or_else(|| unreachable!());
    let stdout = child.stdout.take().unwrap_or_else(|| unreachable!());
    let mut reader = BufReader::new(stdout);

    let mut rpc = |req: Value| -> Value {
        let line = req.to_string();
        writeln!(stdin, "{line}").ok();
        stdin.flush().ok();
        let mut resp_line = String::new();
        reader.read_line(&mut resp_line).ok();
        serde_json::from_str(&resp_line).unwrap_or(Value::Null)
    };

    // 1. Endless microtask must be killed near 400ms (well under 3s).
    let t0 = Instant::now();
    let r1 = rpc(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "codemode_execute",
            "arguments": {
                "code": "async function f(){ await 0; return f(); } return await f();",
                "timeoutMs": 300
            }
        }
    }));
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "microtask loop was not killed promptly: {:?}",
        t0.elapsed()
    );
    assert_eq!(r1["result"]["isError"], json!(true));

    // 2. Catastrophic regex must be killed near 300ms.
    let t1 = Instant::now();
    let r2 = rpc(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "codemode_execute",
            "arguments": {
                "code": "return /^(a+)+$/.test('a'.repeat(35) + '!');",
                "timeoutMs": 300
            }
        }
    }));
    assert!(
        t1.elapsed() < Duration::from_secs(3),
        "regex DoS was not killed promptly: {:?}",
        t1.elapsed()
    );
    assert_eq!(r2["result"]["isError"], json!(true));

    // 3. Object with undefined property succeeds cleanly.
    let r3 = rpc(json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "name": "codemode_execute",
            "arguments": {
                "code": "return { a: undefined, b: 42 };"
            }
        }
    }));
    assert_eq!(r3["result"]["isError"], json!(false));
    assert_eq!(
        r3["result"]["structuredContent"]["value"],
        json!({ "b": 42 })
    );

    // 4. Server is still alive and answers ping.
    let r4 = rpc(json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "ping"
    }));
    assert_eq!(r4["id"], json!(4));
    assert_eq!(r4["result"], json!({}));

    drop(stdin);
    let _ = child.wait();
    let _ = std::fs::remove_file(&catalog_path);
}

#[test]
fn oversized_tool_reply_does_not_shift_subsequent_tool_results() {
    let dir = std::env::temp_dir().join(format!("agent-codemode-m1-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let config_path = dir.join("servers.json");

    let mock_script = r#"
import json, sys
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
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"tools": [
            {"name": "huge", "inputSchema": {"type": "object", "properties": {}}},
            {"name": "echo", "inputSchema": {"type": "object", "required": ["v"], "properties": {"v": {"type": "string"}}}}
        ]}}
    elif m == "tools/call":
        name = msg["params"]["name"]
        if name == "huge":
            # 3 MiB JSON-encoded numbers array that expands past 8 MiB when re-serialised
            # if unguarded; 500_000 copies of 1e15 (~2.5 MiB in input, ~10 MiB as 1000000000000000.0).
            arr_text = "[" + ",".join(["1e15"] * 450000) + "]"
            resp = {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": arr_text}], "isError": False}}
        else:
            resp = {"jsonrpc": "2.0", "id": req_id, "result": {"structuredContent": {"v": msg["params"]["arguments"]["v"]}, "isError": False}}
    else:
        resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "unknown"}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

    let cfg = json!({
        "mcpServers": {
            "srv": {
                "command": "python3",
                "args": ["-u", "-c", mock_script],
                "timeout_ms": 5000
            }
        }
    });
    std::fs::write(&config_path, cfg.to_string()).ok();

    let output = Command::new(bin_path())
        .args([
            "run",
            "--config",
            config_path.to_str().unwrap_or_default(),
            "--timeout-ms",
            "5000",
            "--code",
            r#"
            let hugeErr = null;
            try {
                await tools.srv.huge({});
            } catch (e) {
                hugeErr = String(e);
            }
            const second = await tools.srv.echo({ v: "expected-second" });
            return { hadErr: hugeErr !== null, second };
            "#,
        ])
        .output()
        .ok()
        .unwrap_or_else(|| unreachable!());

    let _ = std::fs::remove_file(&config_path);
    assert!(
        output.status.success(),
        "run failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let parsed: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| unreachable!());
    assert_eq!(parsed["value"]["hadErr"], json!(true));
    assert_eq!(parsed["value"]["second"], json!({ "v": "expected-second" }));
}
