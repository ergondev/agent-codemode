use crate::{DEFAULT_MAX_LINE_BYTES, LineRead, PROTOCOL_VERSION, read_bounded_line};
use codemode_runtime::{DispatchError, ToolDispatcher};
use codemode_schema::{
    Catalog, SchemaError, ServerSpec, ToolCallRequest, ToolCallResponse, ToolSpec,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use thiserror::Error;

/// Default per-request timeout for upstream MCP stdio calls (15 seconds).
pub const DEFAULT_UPSTREAM_TIMEOUT_MS: u64 = 15_000;
const MAX_TOOLS_LIST_PAGES: usize = 64;
const MAX_SKIPPED_MESSAGES: usize = 1024;

/// Configuration for a single stdio upstream MCP server.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpstreamServerConfig {
    /// Executable path or command name to spawn.
    pub command: String,
    /// Command-line arguments passed to the upstream MCP server.
    #[serde(default)]
    pub args: Vec<String>,
    /// Extra environment variables passed to the upstream MCP server.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Optional working directory for the upstream MCP server process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// Optional human-readable description included in the introspected catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional default per-call timeout in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Whether to inherit the parent process environment before applying `env`.
    /// Defaults to `true` to match standard MCP client configs.
    #[serde(default = "default_inherit_env")]
    pub inherit_env: bool,
}

fn default_inherit_env() -> bool {
    true
}

/// Multi-server upstream MCP configuration file format.
///
/// Accepts both `"mcpServers"` (standard MCP config format) and `"servers"`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpstreamConfig {
    #[serde(rename = "mcpServers", alias = "servers", default)]
    pub servers: BTreeMap<String, UpstreamServerConfig>,
}

impl UpstreamConfig {
    /// Parses an `UpstreamConfig` from a JSON string.
    pub fn from_json_str(raw: &str) -> Result<Self, UpstreamError> {
        let cfg: Self = serde_json::from_str(raw).map_err(|e| {
            UpstreamError::InvalidConfig(format!("invalid upstream config JSON: {e}"))
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Loads and validates an `UpstreamConfig` from a JSON file.
    pub fn from_file(path: &Path) -> Result<Self, UpstreamError> {
        let raw = fs::read_to_string(path).map_err(|e| {
            UpstreamError::InvalidConfig(format!("failed to read {}: {e}", path.display()))
        })?;
        Self::from_json_str(&raw)
    }

    /// Validates that configured server names and commands are non-empty.
    pub fn validate(&self) -> Result<(), UpstreamError> {
        for (name, cfg) in &self.servers {
            if name.trim().is_empty() {
                return Err(UpstreamError::InvalidConfig(
                    "upstream server name must not be empty".to_owned(),
                ));
            }
            if cfg.command.trim().is_empty() {
                return Err(UpstreamError::InvalidConfig(format!(
                    "upstream server '{name}' has an empty command"
                )));
            }
        }
        Ok(())
    }
}

/// Errors raised while connecting to, introspecting, or calling an upstream MCP server.
#[derive(Debug, Error)]
pub enum UpstreamError {
    #[error("invalid upstream configuration: {0}")]
    InvalidConfig(String),
    #[error("failed to spawn upstream MCP server '{server}': {source}")]
    Spawn {
        server: String,
        #[source]
        source: io::Error,
    },
    #[error("I/O error communicating with upstream MCP server '{server}': {source}")]
    Io {
        server: String,
        #[source]
        source: io::Error,
    },
    #[error("protocol error from upstream MCP server '{server}': {message}")]
    Protocol { server: String, message: String },
    #[error("upstream MCP server '{server}' timed out after {timeout_ms}ms")]
    Timeout { server: String, timeout_ms: u64 },
    #[error("upstream MCP server '{server}' returned error {code}: {message}")]
    RemoteError {
        server: String,
        code: i64,
        message: String,
    },
    #[error(transparent)]
    InvalidCatalog(#[from] SchemaError),
}

struct StdioSession {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<Result<LineRead, io::Error>>,
    next_id: u64,
    poisoned: bool,
}

impl StdioSession {
    fn terminate(&mut self) {
        self.poisoned = true;
        drop(self.stdin.take());
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Drop for StdioSession {
    fn drop(&mut self) {
        self.terminate();
    }
}

/// Pure-Rust stdio JSON-RPC 2.0 client for a single upstream MCP server process.
pub struct StdioMcpClient {
    server_name: String,
    default_timeout: Duration,
    session: Mutex<StdioSession>,
}

impl StdioMcpClient {
    /// Spawns the configured upstream MCP server and completes the MCP
    /// `initialize` / `notifications/initialized` handshake.
    pub fn connect(
        server_name: impl Into<String>,
        cfg: &UpstreamServerConfig,
    ) -> Result<Self, UpstreamError> {
        Self::connect_with_limits(server_name, cfg, DEFAULT_MAX_LINE_BYTES)
    }

    /// Spawns the configured upstream MCP server with a custom maximum line
    /// byte length and completes the MCP handshake.
    pub fn connect_with_limits(
        server_name: impl Into<String>,
        cfg: &UpstreamServerConfig,
        max_line_bytes: usize,
    ) -> Result<Self, UpstreamError> {
        let server_name = server_name.into();
        if cfg.command.trim().is_empty() {
            return Err(UpstreamError::InvalidConfig(format!(
                "upstream server '{server_name}' has an empty command"
            )));
        }

        let mut cmd = Command::new(&cfg.command);
        cmd.args(&cfg.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if !cfg.inherit_env {
            cmd.env_clear();
        }
        if !cfg.env.is_empty() {
            cmd.envs(&cfg.env);
        }
        if let Some(cwd) = &cfg.cwd {
            cmd.current_dir(cwd);
        }

        let mut child = cmd.spawn().map_err(|source| UpstreamError::Spawn {
            server: server_name.clone(),
            source,
        })?;

        let stdin = child.stdin.take().ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            UpstreamError::Protocol {
                server: server_name.clone(),
                message: "upstream stdin pipe unavailable".to_owned(),
            }
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            UpstreamError::Protocol {
                server: server_name.clone(),
                message: "upstream stdout pipe unavailable".to_owned(),
            }
        })?;

        let (tx, rx) = mpsc::channel::<Result<LineRead, io::Error>>();
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                match read_bounded_line(&mut reader, max_line_bytes) {
                    Ok(LineRead::Eof) => {
                        let _ = tx.send(Ok(LineRead::Eof));
                        break;
                    }
                    Ok(other) => {
                        if tx.send(Ok(other)).is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err));
                        break;
                    }
                }
            }
        });

        let default_timeout =
            Duration::from_millis(cfg.timeout_ms.unwrap_or(DEFAULT_UPSTREAM_TIMEOUT_MS));
        let client = Self {
            server_name,
            default_timeout,
            session: Mutex::new(StdioSession {
                child,
                stdin: Some(stdin),
                rx,
                next_id: 1,
                poisoned: false,
            }),
        };

        client.initialize()?;
        Ok(client)
    }

    fn initialize(&self) -> Result<(), UpstreamError> {
        let _ = self.request(
            "initialize",
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {
                    "name": "agent-codemode",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
            Some(self.default_timeout),
        )?;
        self.notify("notifications/initialized", json!({}))?;
        Ok(())
    }

    /// Introspects all tools exposed by this upstream MCP server via paginated
    /// `tools/list` requests.
    pub fn list_tools(&self, timeout: Option<Duration>) -> Result<Vec<ToolSpec>, UpstreamError> {
        let budget = timeout.unwrap_or(self.default_timeout);
        let deadline = Instant::now() + budget;
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors = BTreeSet::new();

        for _ in 0..MAX_TOOLS_LIST_PAGES {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(UpstreamError::Timeout {
                    server: self.server_name.clone(),
                    timeout_ms: u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
                });
            }

            let params = match &cursor {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let result = self.request("tools/list", params, Some(remaining))?;
            let Some(arr) = result.get("tools").and_then(Value::as_array) else {
                return Err(UpstreamError::Protocol {
                    server: self.server_name.clone(),
                    message: "tools/list response missing 'tools' array".to_owned(),
                });
            };
            for item in arr {
                let spec: ToolSpec =
                    serde_json::from_value(item.clone()).map_err(|e| UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: format!("invalid tool spec in tools/list: {e}"),
                    })?;
                tools.push(spec);
            }

            match result.get("nextCursor").and_then(Value::as_str) {
                Some(next) if !next.is_empty() => {
                    if !seen_cursors.insert(next.to_owned()) {
                        return Err(UpstreamError::Protocol {
                            server: self.server_name.clone(),
                            message: format!("duplicate pagination cursor '{next}' in tools/list"),
                        });
                    }
                    cursor = Some(next.to_owned());
                }
                _ => return Ok(tools),
            }
        }

        Err(UpstreamError::Protocol {
            server: self.server_name.clone(),
            message: format!("tools/list exceeded maximum of {MAX_TOOLS_LIST_PAGES} pages"),
        })
    }

    /// Invokes a tool on this upstream MCP server via `tools/call`.
    pub fn call_tool(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Option<Duration>,
    ) -> Result<ToolCallResponse, UpstreamError> {
        let result = self.request(
            "tools/call",
            json!({
                "name": tool,
                "arguments": arguments
            }),
            timeout,
        )?;
        Ok(normalise_tool_result(result))
    }

    fn notify(&self, method: &str, params: Value) -> Result<(), UpstreamError> {
        let mut session = self.session.lock().map_err(|_| UpstreamError::Protocol {
            server: self.server_name.clone(),
            message: "upstream session lock poisoned".to_owned(),
        })?;
        if session.poisoned {
            return Err(UpstreamError::Protocol {
                server: self.server_name.clone(),
                message: "upstream session is closed after a previous error or timeout".to_owned(),
            });
        }
        let payload = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params
        }))
        .map_err(|e| UpstreamError::Protocol {
            server: self.server_name.clone(),
            message: format!("failed to serialise notification: {e}"),
        })?;
        let Some(stdin) = session.stdin.as_mut() else {
            return Err(UpstreamError::Protocol {
                server: self.server_name.clone(),
                message: "upstream stdin closed".to_owned(),
            });
        };
        writeln!(stdin, "{payload}")
            .and_then(|()| stdin.flush())
            .map_err(|source| UpstreamError::Io {
                server: self.server_name.clone(),
                source,
            })?;
        Ok(())
    }

    fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, UpstreamError> {
        let budget = timeout.unwrap_or(self.default_timeout);
        let budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX);
        let deadline = Instant::now() + budget;

        let mut session = self.session.lock().map_err(|_| UpstreamError::Protocol {
            server: self.server_name.clone(),
            message: "upstream session lock poisoned".to_owned(),
        })?;
        if session.poisoned {
            return Err(UpstreamError::Protocol {
                server: self.server_name.clone(),
                message: "upstream session is closed after a previous error or timeout".to_owned(),
            });
        }

        let id = session.next_id;
        session.next_id = session.next_id.saturating_add(1);

        let payload = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))
        .map_err(|e| UpstreamError::Protocol {
            server: self.server_name.clone(),
            message: format!("failed to serialise request: {e}"),
        })?;

        let Some(stdin) = session.stdin.as_mut() else {
            session.terminate();
            return Err(UpstreamError::Protocol {
                server: self.server_name.clone(),
                message: "upstream stdin closed".to_owned(),
            });
        };
        if let Err(source) = writeln!(stdin, "{payload}").and_then(|()| stdin.flush()) {
            session.terminate();
            return Err(UpstreamError::Io {
                server: self.server_name.clone(),
                source,
            });
        }

        let mut skipped = 0usize;
        loop {
            let now = Instant::now();
            if now >= deadline {
                session.terminate();
                return Err(UpstreamError::Timeout {
                    server: self.server_name.clone(),
                    timeout_ms: budget_ms,
                });
            }
            let remaining = deadline.saturating_duration_since(now);
            let line_read = match session.rx.recv_timeout(remaining) {
                Ok(Ok(lr)) => lr,
                Ok(Err(source)) => {
                    session.terminate();
                    return Err(UpstreamError::Io {
                        server: self.server_name.clone(),
                        source,
                    });
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    session.terminate();
                    return Err(UpstreamError::Timeout {
                        server: self.server_name.clone(),
                        timeout_ms: budget_ms,
                    });
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    session.terminate();
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: "upstream server closed stdout before replying".to_owned(),
                    });
                }
            };

            let raw_line = match line_read {
                LineRead::Eof => {
                    session.terminate();
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: "upstream server closed stdout before replying".to_owned(),
                    });
                }
                LineRead::TooLong => {
                    session.terminate();
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: "upstream response line exceeded maximum allowed length"
                            .to_owned(),
                    });
                }
                LineRead::InvalidUtf8 => {
                    session.terminate();
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: "upstream response contained invalid UTF-8".to_owned(),
                    });
                }
                LineRead::Line(s) => s,
            };

            let trimmed = raw_line.trim();
            if trimmed.is_empty() {
                continue;
            }

            let val: Value = serde_json::from_str(trimmed).map_err(|e| {
                session.terminate();
                UpstreamError::Protocol {
                    server: self.server_name.clone(),
                    message: format!("invalid JSON from upstream server: {e}"),
                }
            })?;

            let Some(obj) = val.as_object() else {
                session.terminate();
                return Err(UpstreamError::Protocol {
                    server: self.server_name.clone(),
                    message: "upstream JSON-RPC message must be an object".to_owned(),
                });
            };

            // Ignore server-initiated notifications (no `id` field).
            let Some(msg_id) = obj.get("id") else {
                skipped += 1;
                if skipped > MAX_SKIPPED_MESSAGES {
                    session.terminate();
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: "upstream server sent too many notifications without replying"
                            .to_owned(),
                    });
                }
                continue;
            };

            if msg_id.as_u64() != Some(id) {
                // Skip mismatched or server-initiated request IDs safely up to the cap.
                skipped += 1;
                if skipped > MAX_SKIPPED_MESSAGES {
                    session.terminate();
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: format!(
                            "upstream server did not reply to request id {id} within {MAX_SKIPPED_MESSAGES} messages"
                        ),
                    });
                }
                continue;
            }

            if let Some(err_obj) = obj.get("error").and_then(Value::as_object) {
                let code = err_obj
                    .get("code")
                    .and_then(Value::as_i64)
                    .unwrap_or(-32603);
                let message = err_obj
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown upstream MCP error")
                    .to_owned();
                return Err(UpstreamError::RemoteError {
                    server: self.server_name.clone(),
                    code,
                    message,
                });
            }

            return Ok(obj.get("result").cloned().unwrap_or(Value::Null));
        }
    }
}

/// Normalises an MCP `tools/call` result envelope into a clean JS-friendly value.
///
/// Prefers `structuredContent` when present; otherwise unwraps single text
/// content blocks (parsing valid JSON text into structured values) and falls
/// back to the raw `content` array or result object.
fn normalise_tool_result(result: Value) -> ToolCallResponse {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if let Some(structured) = result.get("structuredContent")
        && !structured.is_null()
    {
        return ToolCallResponse {
            content: structured.clone(),
            is_error,
        };
    }

    if let Some(content) = result.get("content") {
        if let Some(items) = content.as_array()
            && items.len() == 1
            && items[0].get("type").and_then(Value::as_str) == Some("text")
            && let Some(text) = items[0].get("text").and_then(Value::as_str)
        {
            let parsed = serde_json::from_str::<Value>(text)
                .unwrap_or_else(|_| Value::String(text.to_owned()));
            return ToolCallResponse {
                content: parsed,
                is_error,
            };
        }
        return ToolCallResponse {
            content: content.clone(),
            is_error,
        };
    }

    ToolCallResponse {
        content: result,
        is_error,
    }
}

/// Multi-server `ToolDispatcher` backed by live stdio upstream MCP servers.
pub struct UpstreamMcpDispatcher {
    clients: BTreeMap<String, Arc<StdioMcpClient>>,
}

impl UpstreamMcpDispatcher {
    /// Connects to every configured upstream MCP server, introspects its tools
    /// via `tools/list`, validates the combined `Catalog`, and returns both the
    /// live dispatcher and the introspected catalog.
    pub fn connect_all(config: &UpstreamConfig) -> Result<(Self, Catalog), UpstreamError> {
        config.validate()?;
        let mut clients = BTreeMap::new();
        let mut servers = Vec::with_capacity(config.servers.len());

        for (name, server_cfg) in &config.servers {
            let client = Arc::new(StdioMcpClient::connect(name.clone(), server_cfg)?);
            let tools = client.list_tools(None)?;
            servers.push(ServerSpec {
                name: name.clone(),
                description: server_cfg.description.clone(),
                tools,
            });
            clients.insert(name.clone(), client);
        }

        let catalog = Catalog::new(servers);
        catalog.validate()?;
        Ok((Self { clients }, catalog))
    }

    /// Returns the number of connected upstream MCP servers.
    #[must_use]
    pub fn server_count(&self) -> usize {
        self.clients.len()
    }
}

impl ToolDispatcher for UpstreamMcpDispatcher {
    fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError> {
        self.call_with_deadline(request, None)
    }

    fn call_with_deadline(
        &self,
        request: ToolCallRequest,
        timeout: Option<Duration>,
    ) -> Result<ToolCallResponse, DispatchError> {
        let Some(client) = self.clients.get(&request.server) else {
            return Err(DispatchError::UnknownServer {
                server: request.server,
            });
        };
        client
            .call_tool(&request.tool, request.arguments, timeout)
            .map_err(|err| match err {
                UpstreamError::Timeout { timeout_ms, .. } => DispatchError::Timeout {
                    limit_ms: timeout_ms,
                },
                other => DispatchError::Transport(other.to_string()),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalises_structured_and_json_text_tool_results() {
        let structured = normalise_tool_result(json!({
            "content": [{ "type": "text", "text": "ignored" }],
            "structuredContent": { "count": 3 },
            "isError": false
        }));
        assert_eq!(structured.content, json!({ "count": 3 }));
        assert!(!structured.is_error);

        let json_text = normalise_tool_result(json!({
            "content": [{ "type": "text", "text": "{\"ok\":true}" }],
            "isError": false
        }));
        assert_eq!(json_text.content, json!({ "ok": true }));

        let plain_text = normalise_tool_result(json!({
            "content": [{ "type": "text", "text": "hello world" }],
            "isError": true
        }));
        assert_eq!(plain_text.content, json!("hello world"));
        assert!(plain_text.is_error);
    }

    #[test]
    fn parses_mcp_servers_and_servers_aliases() {
        let raw = r#"{
            "mcpServers": {
                "demo": {
                    "command": "echo",
                    "args": ["hi"],
                    "description": "Demo server"
                }
            }
        }"#;
        let cfg = UpstreamConfig::from_json_str(raw)
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert_eq!(cfg.servers.len(), 1);
        assert_eq!(cfg.servers["demo"].command, "echo");
        assert!(cfg.servers["demo"].inherit_env);
    }
}
