use codemode_runtime::{CodemodeRuntime, DispatchError, ExecutionLimits, ToolDispatcher};
use codemode_schema::{Catalog, ToolCallRequest, ToolCallResponse};
use codemode_tsgen::{TsGenOptions, generate_declarations};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::sync::Arc;
use thiserror::Error;

const PROTOCOL_VERSION: &str = "2024-11-05";

/// Errors returned by the stdio MCP server loop.
#[derive(Debug, Error)]
pub enum McpError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

/// JSON-RPC 2.0 request envelope.
#[derive(Debug, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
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
        }
    }

    /// Runs the line-delimited JSON-RPC stdio loop until EOF.
    pub fn serve_stdio<R: BufRead, W: Write>(
        &self,
        mut reader: R,
        mut writer: W,
    ) -> Result<(), McpError> {
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader.read_line(&mut line)?;
            if read == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let response = match serde_json::from_str::<JsonRpcRequest>(trimmed) {
                Ok(req) => self.handle_request(req),
                Err(err) => Some(JsonRpcResponse {
                    jsonrpc: "2.0",
                    id: Value::Null,
                    result: None,
                    error: Some(JsonRpcError {
                        code: -32700,
                        message: format!("parse error: {err}"),
                    }),
                }),
            };
            if let Some(resp) = response {
                let encoded = serde_json::to_string(&resp)?;
                writeln!(writer, "{encoded}")?;
                writer.flush()?;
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
                    limits.max_wall_time_ms = req_ms.min(self.max_limits.max_wall_time_ms);
                }

                let runtime = match CodemodeRuntime::new(
                    self.catalog.clone(),
                    Arc::clone(&self.dispatcher),
                    limits,
                ) {
                    Ok(rt) => rt,
                    Err(err) => return tool_text_err(id, err.to_string()),
                };

                match runtime.execute(code) {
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
}
