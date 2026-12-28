pub mod upstream;

use codemode_runtime::subprocess::SubprocessExecutor;
use codemode_runtime::{CodemodeRuntime, DispatchError, ExecutionLimits, ToolDispatcher};
use codemode_schema::{Catalog, ToolCallRequest, ToolCallResponse};
use codemode_tsgen::{TsGenOptions, generate_declarations};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::sync::Arc;
use thiserror::Error;

pub(crate) const PROTOCOL_VERSION: &str = "2024-11-05";
/// Default maximum byte length of a single JSON-RPC stdio line (4 MiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Errors returned by the stdio MCP server loop.
#[derive(Debug, Error)]
pub enum McpError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Validated JSON-RPC 2.0 request envelope.
#[derive(Debug)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    /// `None` means the `id` field was omitted (notification).
    /// `Some(Value::Null)` means `"id": null` was explicitly sent and requires a response.
    pub id: Option<Value>,
    pub method: String,
    pub params: Value,
}

/// JSON-RPC 2.0 response envelope.
#[derive(Debug, Serialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: &'static str,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Serialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
}

/// Simple fixture-backed dispatcher useful for deterministic tests and dry runs.
#[derive(Debug, Default)]
pub struct FixtureDispatcher {
    responses: BTreeMap<(String, String), Value>,
}

impl FixtureDispatcher {
    #[must_use]
    pub fn new(responses: BTreeMap<(String, String), Value>) -> Self {
        Self { responses }
    }
}

impl ToolDispatcher for FixtureDispatcher {
    fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError> {
        let key = (request.server.clone(), request.tool.clone());
        match self.responses.get(&key) {
            Some(val) => Ok(ToolCallResponse {
                content: val.clone(),
                is_error: false,
            }),
            None => Err(DispatchError::UnknownTool {
                server: request.server,
                tool: request.tool,
            }),
        }
    }
}

/// Stdio MCP server exposing Code Mode introspection, binding generation, and
/// sandboxed execution.
pub struct McpServer {
    catalog: Catalog,
    dispatcher: Arc<dyn ToolDispatcher>,
    max_limits: ExecutionLimits,
    subprocess: Option<SubprocessExecutor>,
    max_line_bytes: usize,
}

impl McpServer {
    #[must_use]
    pub fn new(
        catalog: Catalog,
        dispatcher: Arc<dyn ToolDispatcher>,
        max_limits: ExecutionLimits,
    ) -> Self {
        Self {
            catalog,
            dispatcher,
            max_limits,
            subprocess: None,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    /// Configures a subprocess executor so each `codemode_execute` call runs in
    /// an isolated, killable, memory-limited child process.
    #[must_use]
    pub fn with_subprocess_executor(mut self, executor: SubprocessExecutor) -> Self {
        self.subprocess = Some(executor);
        self
    }

    /// Overrides the maximum accepted stdio JSON-RPC line length in bytes.
    #[must_use]
    pub fn with_max_line_bytes(mut self, max_line_bytes: usize) -> Self {
        self.max_line_bytes = max_line_bytes;
        self
    }

    /// Runs the line-delimited JSON-RPC stdio loop until EOF.
    ///
    /// Lines exceeding `max_line_bytes` or containing invalid UTF-8 produce a
    /// JSON-RPC `-32700` parse error without terminating the server loop.
    pub fn serve_stdio<R: BufRead, W: Write>(
        &self,
        mut reader: R,
        mut writer: W,
    ) -> Result<(), McpError> {
        loop {
            let line = match read_bounded_line(&mut reader, self.max_line_bytes)? {
                LineRead::Eof => break,
                LineRead::TooLong => {
                    let resp = error_response(
                        Value::Null,
                        -32700,
                        format!(
                            "parse error: request line exceeds limit of {} bytes",
                            self.max_line_bytes
                        ),
                    );
                    write_response(&mut writer, &resp)?;
                    continue;
                }
                LineRead::InvalidUtf8 => {
                    let resp = error_response(
                        Value::Null,
                        -32700,
                        "parse error: request is not valid UTF-8",
                    );
                    write_response(&mut writer, &resp)?;
                    continue;
                }
                LineRead::Line(s) => s,
            };

            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let response = match parse_jsonrpc_request(trimmed) {
                Ok(req) => self.handle_request(req),
                Err(resp) => Some(resp),
            };
            if let Some(resp) = response {
                write_response(&mut writer, &resp)?;
            }
        }
        Ok(())
    }

    /// Dispatches a single JSON-RPC request. Returns `None` for notifications.
    #[must_use]
    pub fn handle_request(&self, req: JsonRpcRequest) -> Option<JsonRpcResponse> {
        let id = req.id?;
        if req.jsonrpc != "2.0" {
            return Some(error_response(id, -32600, "jsonrpc must be '2.0'"));
        }

        let resp = match req.method.as_str() {
            "initialize" => ok_response(
                id,
                json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "agent-codemode",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            ),
            "ping" => ok_response(id, json!({})),
            "tools/list" => ok_response(id, json!({ "tools": tool_definitions() })),
            "tools/call" => self.handle_tool_call(id, &req.params),
            other => error_response(id, -32601, format!("method not found: {other}")),
        };
        Some(resp)
    }

    fn handle_tool_call(&self, id: Value, params: &Value) -> JsonRpcResponse {
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return error_response(id, -32602, "missing string field 'name'");
        };
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));

        match name {
            "codemode_list_servers" => {
                let servers: Vec<Value> = self
                    .catalog
                    .servers
                    .iter()
                    .map(|s| {
                        json!({
                            "name": s.name,
                            "description": s.description,
                            "toolCount": s.tools.len(),
                            "tools": s.tools.iter().map(|t| t.name.as_str()).collect::<Vec<_>>()
                        })
                    })
                    .collect();
                tool_text_ok(id, &json!({ "servers": servers }))
            }
            "codemode_get_bindings" => {
                let filter: Vec<String> = args
                    .get("servers")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToOwned::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let filtered = self.catalog.filter_servers(&filter);
                match generate_declarations(&filtered, &TsGenOptions::default()) {
                    Ok(dts) => ok_response(
                        id,
                        json!({
                            "content": [{ "type": "text", "text": dts }],
                            "isError": false
                        }),
                    ),
                    Err(err) => tool_text_err(id, err.to_string()),
                }
            }
            "codemode_execute" => {
                let Some(code) = args.get("code").and_then(Value::as_str) else {
                    return error_response(id, -32602, "missing string field 'arguments.code'");
                };
                let mut limits = self.max_limits.clone();
                if let Some(req_calls) = args.get("maxToolCalls").and_then(Value::as_u64)
                    && let Ok(parsed) = usize::try_from(req_calls)
                {
                    limits.max_tool_calls = parsed.min(self.max_limits.max_tool_calls);
                }
                if let Some(req_ms) = args.get("timeoutMs").and_then(Value::as_u64) {
                    let min_ms = 100_u64.min(self.max_limits.max_wall_time_ms);
                    limits.max_wall_time_ms =
                        req_ms.clamp(min_ms, self.max_limits.max_wall_time_ms);
                }

                let exec_result = if let Some(executor) = &self.subprocess {
                    executor.execute(&self.catalog, &self.dispatcher, &limits, code)
                } else {
                    match CodemodeRuntime::new(
                        self.catalog.clone(),
                        Arc::clone(&self.dispatcher),
                        limits,
                    ) {
                        Ok(rt) => rt.execute(code),
                        Err(err) => Err(err),
                    }
                };

                match exec_result {
                    Ok(output) => match serde_json::to_value(output) {
                        Ok(val) => tool_text_ok(id, &val),
                        Err(err) => tool_text_err(id, err.to_string()),
                    },
                    Err(err) => tool_text_err(id, err.to_string()),
                }
            }
            unknown => error_response(id, -32602, format!("unknown tool '{unknown}'")),
        }
    }
}

pub(crate) enum LineRead {
    Eof,
    TooLong,
    InvalidUtf8,
    Line(String),
}

pub(crate) fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<LineRead, std::io::Error> {
    let mut buf = Vec::new();
    let mut overflow = false;

    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if overflow {
                return Ok(LineRead::TooLong);
            }
            if buf.is_empty() {
                return Ok(LineRead::Eof);
            }
            break;
        }

        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            if !overflow && buf.len().saturating_add(newline_pos) <= max_bytes {
                buf.extend_from_slice(&available[..newline_pos]);
            } else {
                overflow = true;
            }
            reader.consume(newline_pos + 1);
            if overflow {
                return Ok(LineRead::TooLong);
            }
            break;
        }

        let len = available.len();
        if !overflow && buf.len().saturating_add(len) <= max_bytes {
            buf.extend_from_slice(available);
        } else {
            overflow = true;
            buf.clear();
        }
        reader.consume(len);
    }

    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    match String::from_utf8(buf) {
        Ok(s) => Ok(LineRead::Line(s)),
        Err(_) => Ok(LineRead::InvalidUtf8),
    }
}

fn parse_jsonrpc_request(raw: &str) -> Result<JsonRpcRequest, JsonRpcResponse> {
    let val: Value = serde_json::from_str(raw)
        .map_err(|err| error_response(Value::Null, -32700, format!("parse error: {err}")))?;
    let Some(obj) = val.as_object() else {
        return Err(error_response(
            Value::Null,
            -32600,
            "invalid request: JSON-RPC message must be an object",
        ));
    };

    let id = match obj.get("id") {
        None => None,
        Some(v @ (Value::String(_) | Value::Number(_) | Value::Null)) => Some(v.clone()),
        Some(_) => {
            return Err(error_response(
                Value::Null,
                -32600,
                "invalid request: 'id' must be a string, number, or null",
            ));
        }
    };

    let Some(jsonrpc) = obj.get("jsonrpc").and_then(Value::as_str) else {
        return Err(error_response(
            id.unwrap_or(Value::Null),
            -32600,
            "invalid request: missing string field 'jsonrpc'",
        ));
    };
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return Err(error_response(
            id.unwrap_or(Value::Null),
            -32600,
            "invalid request: missing string field 'method'",
        ));
    };
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    if !matches!(params, Value::Null | Value::Object(_) | Value::Array(_)) {
        return Err(error_response(
            id.unwrap_or(Value::Null),
            -32600,
            "invalid request: 'params' must be an object or array",
        ));
    }

    Ok(JsonRpcRequest {
        jsonrpc: jsonrpc.to_owned(),
        id,
        method: method.to_owned(),
        params,
    })
}

fn write_response<W: Write>(writer: &mut W, resp: &JsonRpcResponse) -> Result<(), McpError> {
    let encoded = serde_json::to_string(resp)?;
    writeln!(writer, "{encoded}")?;
    writer.flush()?;
    Ok(())
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "codemode_list_servers",
            "description": "List introspected MCP servers and available tool names.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }
        },
        {
            "name": "codemode_get_bindings",
            "description": "Generate strongly-typed TypeScript (.d.ts) bindings for all or selected MCP servers.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "servers": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional subset of server names to include."
                    }
                },
                "additionalProperties": false
            }
        },
        {
            "name": "codemode_execute",
            "description": "Execute a TypeScript or JavaScript snippet inside the sandboxed Code Mode runtime with typed MCP tool bindings.",
            "inputSchema": {
                "type": "object",
                "required": ["code"],
                "properties": {
                    "code": {
                        "type": "string",
                        "description": "TypeScript or JavaScript snippet body (supports top-level await and return)."
                    },
                    "maxToolCalls": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Optional per-run cap on host tool calls (clamped to server maximum)."
                    },
                    "timeoutMs": {
                        "type": "integer",
                        "minimum": 100,
                        "description": "Optional per-run wall-clock timeout in milliseconds (clamped to server maximum)."
                    }
                },
                "additionalProperties": false
            }
        }
    ])
}

fn ok_response(id: Value, result: Value) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0",
        id,
        result: Some(result),
        error: None,
    }
}

fn error_response(id: Value, code: i32, message: impl Into<String>) -> JsonRpcResponse {
    JsonRpcResponse {
        jsonrpc: "2.0",
        id,
        result: None,
        error: Some(JsonRpcError {
            code,
            message: message.into(),
        }),
    }
}

fn tool_text_ok(id: Value, payload: &Value) -> JsonRpcResponse {
    let text = serde_json::to_string_pretty(payload).unwrap_or_else(|_| "{}".to_owned());
    ok_response(
        id,
        json!({
            "content": [{ "type": "text", "text": text }],
            "structuredContent": payload,
            "isError": false
        }),
    )
}

fn tool_text_err(id: Value, message: String) -> JsonRpcResponse {
    ok_response(
        id,
        json!({
            "content": [{ "type": "text", "text": message }],
            "isError": true
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use codemode_schema::{ServerSpec, ToolSpec};
    use std::io::Cursor;

    fn test_server() -> McpServer {
        let catalog = Catalog::new(vec![ServerSpec {
            name: "demo".into(),
            description: Some("Demo MCP server".into()),
            tools: vec![ToolSpec {
                name: "ping".into(),
                description: Some("Returns pong".into()),
                input_schema: json!({ "type": "object", "properties": {} }),
                output_schema: None,
            }],
        }]);
        let mut responses = BTreeMap::new();
        responses.insert(("demo".into(), "ping".into()), json!({ "ok": true }));
        McpServer::new(
            catalog,
            Arc::new(FixtureDispatcher::new(responses)),
            ExecutionLimits::default(),
        )
    }

    #[test]
    fn stdio_roundtrip_handles_initialize_bindings_and_execute() {
        let server = test_server();
        let input = concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"codemode_get_bindings\",\"arguments\":{}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"codemode_execute\",\"arguments\":{\"code\":\"const r = await tools.demo.ping({}); return { pong: r.ok };\"}}}\n"
        );
        let mut out = Vec::new();
        server
            .serve_stdio(Cursor::new(input.as_bytes()), &mut out)
            .ok()
            .unwrap_or_else(|| unreachable!());

        let text = String::from_utf8(out).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("agent-codemode"));
        assert!(lines[1].contains("DemoPingInput"));
        assert!(lines[2].contains("\"pong\":true"));
    }

    #[test]
    fn survives_oversized_lines_invalid_utf8_and_strict_jsonrpc_validation() {
        let server = test_server().with_max_line_bytes(128);
        let mut raw = Vec::new();
        // 1. Oversized line (>128 bytes)
        raw.extend_from_slice(&vec![b'x'; 512]);
        raw.push(b'\n');
        // 2. Invalid UTF-8
        raw.extend_from_slice(&[0xff, 0xfe, b'\n']);
        // 3. Array request (rejected as -32600)
        raw.extend_from_slice(b"[\"2.0\",7,\"ping\",{}]\n");
        // 4. Object id (rejected as -32600)
        raw.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":{},\"method\":\"ping\"}\n");
        // 5. Explicit id: null gets a response
        raw.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"ping\"}\n");
        // 6. Valid ping still works after all errors
        raw.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}\n");

        let mut out = Vec::new();
        server
            .serve_stdio(Cursor::new(raw), &mut out)
            .ok()
            .unwrap_or_else(|| unreachable!());

        let text = String::from_utf8(out).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 6);
        assert!(lines[0].contains("-32700"));
        assert!(lines[1].contains("-32700"));
        assert!(lines[2].contains("-32600"));
        assert!(lines[3].contains("-32600"));
        assert!(lines[4].contains("\"id\":null"));
        assert!(lines[4].contains("\"result\":{}"));
        assert!(lines[5].contains("\"id\":9"));
        assert!(lines[5].contains("\"result\":{}"));
    }

    #[test]
    fn max_tool_calls_zero_cannot_be_raised_by_client() {
        let catalog = Catalog::new(vec![ServerSpec {
            name: "demo".into(),
            description: None,
            tools: vec![ToolSpec {
                name: "ping".into(),
                description: None,
                input_schema: json!({ "type": "object", "properties": {} }),
                output_schema: None,
            }],
        }]);
        let mut responses = BTreeMap::new();
        responses.insert(("demo".into(), "ping".into()), json!({ "ok": true }));
        let limits = ExecutionLimits {
            max_tool_calls: 0,
            ..ExecutionLimits::default()
        };
        let server = McpServer::new(catalog, Arc::new(FixtureDispatcher::new(responses)), limits);
        let input = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"codemode_execute\",\"arguments\":{\"code\":\"return await tools.demo.ping({});\",\"maxToolCalls\":5}}}\n";
        let mut out = Vec::new();
        server
            .serve_stdio(Cursor::new(input.as_bytes()), &mut out)
            .ok()
            .unwrap_or_else(|| unreachable!());
        let parsed: Value = serde_json::from_slice(&out).unwrap_or(Value::Null);
        assert_eq!(parsed["result"]["isError"], json!(true));
        let msg = parsed["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default();
        assert!(
            msg.contains("tool call budget exceeded"),
            "expected budget error, got: {msg}"
        );
    }
}
