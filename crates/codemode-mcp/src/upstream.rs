use crate::{DEFAULT_MAX_LINE_BYTES, LineRead, PROTOCOL_VERSION, read_bounded_line};
use codemode_runtime::{DispatchError, ToolDispatcher};
use codemode_schema::{
    Catalog, SchemaError, ServerSpec, ToolCallRequest, ToolCallResponse, ToolSpec,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use thiserror::Error;

/// Default per-request timeout for upstream MCP stdio calls (15 seconds).
pub const DEFAULT_UPSTREAM_TIMEOUT_MS: u64 = 15_000;
const MAX_DEADLINE_MS: u64 = 24 * 60 * 60 * 1_000;
const MAX_TOOLS_LIST_PAGES: usize = 64;
const MAX_SKIPPED_MESSAGES: usize = 1024;
/// Bounded stdout queue depth so an idle or flooding upstream applies backpressure.
const STDOUT_QUEUE_CAPACITY: usize = 16;
/// Maximum tools accepted from a single upstream MCP server during introspection.
pub const MAX_TOOLS_PER_SERVER: usize = 1_024;
/// Maximum serialised catalog bytes accepted from a single upstream MCP server (4 MiB).
pub const MAX_CATALOG_BYTES_PER_SERVER: usize = 4 * 1024 * 1024;
/// Safe baseline environment variables forwarded when `inherit_env` is `false` (default).
const DEFAULT_SAFE_ENV_KEYS: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TERM", "LANG", "LC_ALL",
];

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
    /// Whether to inherit the full parent process environment before applying `env`.
    /// Defaults to `false` (only a safe allowlist such as `PATH`/`HOME`/`USER` is
    /// inherited unless explicitly opted in).
    #[serde(default)]
    pub inherit_env: bool,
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

    /// Returns a filtered copy containing only the requested server names.
    /// When `names` is empty, returns a clone of `self`.
    #[must_use]
    pub fn filter_servers(&self, names: &[String]) -> Self {
        if names.is_empty() {
            return self.clone();
        }
        let wanted: BTreeSet<&str> = names.iter().map(String::as_str).collect();
        let servers = self
            .servers
            .iter()
            .filter(|(k, _)| wanted.contains(k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Self { servers }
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

struct AsyncPipeWriter {
    req_tx: Option<mpsc::SyncSender<String>>,
    ack_rx: mpsc::Receiver<io::Result<()>>,
}

impl AsyncPipeWriter {
    fn spawn<W: Write + Send + 'static>(mut writer: W) -> Self {
        let (req_tx, req_rx) = mpsc::sync_channel::<String>(1);
        let (ack_tx, ack_rx) = mpsc::sync_channel::<io::Result<()>>(1);
        thread::spawn(move || {
            while let Ok(line) = req_rx.recv() {
                let res = writeln!(writer, "{line}").and_then(|()| writer.flush());
                let failed = res.is_err();
                if ack_tx.send(res).is_err() || failed {
                    break;
                }
            }
        });
        Self {
            req_tx: Some(req_tx),
            ack_rx,
        }
    }

    fn write_line_until(
        &mut self,
        server_name: &str,
        line: String,
        deadline: Instant,
        budget_ms: u64,
    ) -> Result<(), UpstreamError> {
        let now = Instant::now();
        if now >= deadline {
            return Err(UpstreamError::Timeout {
                server: server_name.to_owned(),
                timeout_ms: budget_ms,
            });
        }
        let Some(tx) = self.req_tx.as_ref() else {
            return Err(UpstreamError::Protocol {
                server: server_name.to_owned(),
                message: "upstream stdin writer is closed".to_owned(),
            });
        };
        tx.send(line).map_err(|_| UpstreamError::Protocol {
            server: server_name.to_owned(),
            message: "upstream stdin writer exited unexpectedly".to_owned(),
        })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        match self.ack_rx.recv_timeout(remaining) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(source)) => Err(UpstreamError::Io {
                server: server_name.to_owned(),
                source,
            }),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(UpstreamError::Timeout {
                server: server_name.to_owned(),
                timeout_ms: budget_ms,
            }),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(UpstreamError::Protocol {
                server: server_name.to_owned(),
                message: "upstream stdin writer disconnected".to_owned(),
            }),
        }
    }

    fn close(&mut self) {
        self.req_tx.take();
    }
}

struct StdioSession {
    child: Child,
    writer: AsyncPipeWriter,
    rx: mpsc::Receiver<Result<LineRead, io::Error>>,
    next_id: u64,
}

impl StdioSession {
    fn terminate(&mut self) {
        self.writer.close();
        kill_child_process_tree(&mut self.child);
    }
}

#[cfg(unix)]
fn kill_child_process_tree(child: &mut Child) {
    if let Ok(raw_pid) = i32::try_from(child.id())
        && let Some(pgid) = rustix::process::Pid::from_raw(raw_pid)
    {
        let _ = rustix::process::kill_process_group(pgid, rustix::process::Signal::KILL);
    }
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(not(unix))]
fn kill_child_process_tree(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for StdioSession {
    fn drop(&mut self) {
        self.terminate();
    }
}

fn compute_deadline(now: Instant, budget: Duration) -> Instant {
    let clamped = budget.min(Duration::from_millis(MAX_DEADLINE_MS));
    now.checked_add(clamped)
        .unwrap_or(now + Duration::from_secs(3_600))
}

fn spawn_session(
    server_name: &str,
    cfg: &UpstreamServerConfig,
    max_line_bytes: usize,
) -> Result<StdioSession, UpstreamError> {
    let mut cmd = Command::new(&cfg.command);
    cmd.args(&cfg.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    if !cfg.inherit_env {
        cmd.env_clear();
        for key in DEFAULT_SAFE_ENV_KEYS {
            if let Ok(val) = env::var(key) {
                cmd.env(key, val);
            }
        }
    }
    if !cfg.env.is_empty() {
        cmd.envs(&cfg.env);
    }
    if let Some(cwd) = &cfg.cwd {
        cmd.current_dir(cwd);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }

    let mut child = cmd.spawn().map_err(|source| UpstreamError::Spawn {
        server: server_name.to_owned(),
        source,
    })?;

    let stdin = child.stdin.take().ok_or_else(|| {
        let _ = child.kill();
        let _ = child.wait();
        UpstreamError::Protocol {
            server: server_name.to_owned(),
            message: "upstream stdin pipe unavailable".to_owned(),
        }
    })?;
    let stdout = child.stdout.take().ok_or_else(|| {
        let _ = child.kill();
        let _ = child.wait();
        UpstreamError::Protocol {
            server: server_name.to_owned(),
            message: "upstream stdout pipe unavailable".to_owned(),
        }
    })?;

    let writer = AsyncPipeWriter::spawn(stdin);
    let (tx, rx) = mpsc::sync_channel::<Result<LineRead, io::Error>>(STDOUT_QUEUE_CAPACITY);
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

    Ok(StdioSession {
        child,
        writer,
        rx,
        next_id: 1,
    })
}

/// Pure-Rust stdio JSON-RPC 2.0 client for a single upstream MCP server process.
///
/// Automatically respawns and re-initialises the child process on the next call
/// if a previous request timed out or encountered a transport/protocol error.
pub struct StdioMcpClient {
    server_name: String,
    config: UpstreamServerConfig,
    default_timeout: Duration,
    max_line_bytes: usize,
    session: Mutex<Option<StdioSession>>,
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

        let default_timeout =
            Duration::from_millis(cfg.timeout_ms.unwrap_or(DEFAULT_UPSTREAM_TIMEOUT_MS));
        let client = Self {
            server_name,
            config: cfg.clone(),
            default_timeout,
            max_line_bytes,
            session: Mutex::new(None),
        };

        let deadline = compute_deadline(Instant::now(), default_timeout);
        let budget_ms = u64::try_from(default_timeout.as_millis()).unwrap_or(u64::MAX);
        let mut guard = client.session.lock().map_err(|_| UpstreamError::Protocol {
            server: client.server_name.clone(),
            message: "upstream session lock poisoned".to_owned(),
        })?;
        client.ensure_connected(&mut guard, deadline, budget_ms)?;
        drop(guard);
        Ok(client)
    }

    fn ensure_connected(
        &self,
        slot: &mut Option<StdioSession>,
        deadline: Instant,
        budget_ms: u64,
    ) -> Result<(), UpstreamError> {
        if slot.is_some() {
            return Ok(());
        }
        let mut session = spawn_session(&self.server_name, &self.config, self.max_line_bytes)?;
        let init_res = send_request_on_session(
            &self.server_name,
            &mut session,
            "initialize",
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {
                    "name": "agent-codemode",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
            deadline,
            budget_ms,
        );
        if let Err(err) = init_res {
            session.terminate();
            return Err(err);
        }
        let notify_res = send_notification_on_session(
            &self.server_name,
            &mut session,
            "notifications/initialized",
            json!({}),
            deadline,
            budget_ms,
        );
        if let Err(err) = notify_res {
            session.terminate();
            return Err(err);
        }
        *slot = Some(session);
        Ok(())
    }

    fn effective_budget(&self, timeout: Option<Duration>) -> Duration {
        match timeout {
            Some(t) => t.min(self.default_timeout),
            None => self.default_timeout,
        }
    }

    /// Introspects all tools exposed by this upstream MCP server via paginated
    /// `tools/list` requests.
    pub fn list_tools(&self, timeout: Option<Duration>) -> Result<Vec<ToolSpec>, UpstreamError> {
        let budget = self.effective_budget(timeout);
        let budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX);
        let deadline = compute_deadline(Instant::now(), budget);
        let mut tools = Vec::new();
        let mut total_bytes = 0usize;
        let mut cursor: Option<String> = None;
        let mut seen_cursors = BTreeSet::new();

        for _ in 0..MAX_TOOLS_LIST_PAGES {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(UpstreamError::Timeout {
                    server: self.server_name.clone(),
                    timeout_ms: budget_ms,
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
                if tools.len() >= MAX_TOOLS_PER_SERVER {
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: format!(
                            "tools/list exceeded maximum of {MAX_TOOLS_PER_SERVER} tools"
                        ),
                    });
                }
                let item_bytes = serde_json::to_vec(item)
                    .map(|v| v.len())
                    .unwrap_or(usize::MAX);
                total_bytes = total_bytes.saturating_add(item_bytes);
                if total_bytes > MAX_CATALOG_BYTES_PER_SERVER {
                    return Err(UpstreamError::Protocol {
                        server: self.server_name.clone(),
                        message: format!(
                            "tools/list catalog exceeded maximum of {MAX_CATALOG_BYTES_PER_SERVER} bytes"
                        ),
                    });
                }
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

    fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> Result<Value, UpstreamError> {
        let budget = self.effective_budget(timeout);
        let budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX);
        let deadline = compute_deadline(Instant::now(), budget);

        let mut guard = self.session.lock().map_err(|_| UpstreamError::Protocol {
            server: self.server_name.clone(),
            message: "upstream session lock poisoned".to_owned(),
        })?;

        if Instant::now() >= deadline {
            return Err(UpstreamError::Timeout {
                server: self.server_name.clone(),
                timeout_ms: budget_ms,
            });
        }

        self.ensure_connected(&mut guard, deadline, budget_ms)?;
        let Some(session) = guard.as_mut() else {
            return Err(UpstreamError::Protocol {
                server: self.server_name.clone(),
                message: "upstream session unavailable after connect".to_owned(),
            });
        };

        let res = send_request_on_session(
            &self.server_name,
            session,
            method,
            params,
            deadline,
            budget_ms,
        );
        match &res {
            // Remote JSON-RPC errors keep the transport clean and reusable.
            Ok(_) | Err(UpstreamError::RemoteError { .. }) => res,
            // Timeouts, I/O errors, and protocol desyncs tear down the session so
            // the next call cleanly respawns the upstream process.
            Err(_) => {
                if let Some(mut dead) = guard.take() {
                    dead.terminate();
                }
                res
            }
        }
    }
}

fn send_notification_on_session(
    server_name: &str,
    session: &mut StdioSession,
    method: &str,
    params: Value,
    deadline: Instant,
    budget_ms: u64,
) -> Result<(), UpstreamError> {
    let payload = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params
    }))
    .map_err(|e| UpstreamError::Protocol {
        server: server_name.to_owned(),
        message: format!("failed to serialise notification: {e}"),
    })?;
    session
        .writer
        .write_line_until(server_name, payload, deadline, budget_ms)
}

fn send_request_on_session(
    server_name: &str,
    session: &mut StdioSession,
    method: &str,
    params: Value,
    deadline: Instant,
    budget_ms: u64,
) -> Result<Value, UpstreamError> {
    if Instant::now() >= deadline {
        return Err(UpstreamError::Timeout {
            server: server_name.to_owned(),
            timeout_ms: budget_ms,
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
        server: server_name.to_owned(),
        message: format!("failed to serialise request: {e}"),
    })?;

    session
        .writer
        .write_line_until(server_name, payload, deadline, budget_ms)?;

    let mut skipped = 0usize;
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(UpstreamError::Timeout {
                server: server_name.to_owned(),
                timeout_ms: budget_ms,
            });
        }
        let remaining = deadline.saturating_duration_since(now);
        let line_read = match session.rx.recv_timeout(remaining) {
            Ok(Ok(lr)) => lr,
            Ok(Err(source)) => {
                return Err(UpstreamError::Io {
                    server: server_name.to_owned(),
                    source,
                });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(UpstreamError::Timeout {
                    server: server_name.to_owned(),
                    timeout_ms: budget_ms,
                });
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream server closed stdout before replying".to_owned(),
                });
            }
        };

        let raw_line = match line_read {
            LineRead::Eof => {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream server closed stdout before replying".to_owned(),
                });
            }
            LineRead::TooLong => {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream response line exceeded maximum allowed length".to_owned(),
                });
            }
            LineRead::InvalidUtf8 => {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream response contained invalid UTF-8".to_owned(),
                });
            }
            LineRead::Line(s) => s,
        };

        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let val: Value = serde_json::from_str(trimmed).map_err(|e| UpstreamError::Protocol {
            server: server_name.to_owned(),
            message: format!("invalid JSON from upstream server: {e}"),
        })?;

        let Some(obj) = val.as_object() else {
            return Err(UpstreamError::Protocol {
                server: server_name.to_owned(),
                message: "upstream JSON-RPC message must be an object".to_owned(),
            });
        };

        if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return Err(UpstreamError::Protocol {
                server: server_name.to_owned(),
                message: "upstream JSON-RPC message missing jsonrpc: '2.0'".to_owned(),
            });
        }

        // Messages with a `method` field are server-initiated notifications or
        // requests (never replies to our pending request, even if they reuse `id`).
        if let Some(srv_method) = obj.get("method").and_then(Value::as_str) {
            if let Some(req_id) = obj.get("id") {
                let reply = if srv_method == "ping" {
                    json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {}
                    })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {
                            "code": -32601,
                            "message": format!("client does not implement method '{srv_method}'")
                        }
                    })
                };
                if let Ok(encoded) = serde_json::to_string(&reply) {
                    session
                        .writer
                        .write_line_until(server_name, encoded, deadline, budget_ms)?;
                }
            }
            skipped += 1;
            if skipped > MAX_SKIPPED_MESSAGES {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream server sent too many messages without replying".to_owned(),
                });
            }
            continue;
        }

        let Some(msg_id) = obj.get("id") else {
            return Err(UpstreamError::Protocol {
                server: server_name.to_owned(),
                message: "upstream JSON-RPC response missing 'id'".to_owned(),
            });
        };

        if msg_id.as_u64() != Some(id) {
            skipped += 1;
            if skipped > MAX_SKIPPED_MESSAGES {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: format!(
                        "upstream server did not reply to request id {id} within {MAX_SKIPPED_MESSAGES} messages"
                    ),
                });
            }
            continue;
        }

        let has_result = obj.contains_key("result");
        let has_error = obj.contains_key("error");
        if has_result == has_error {
            return Err(UpstreamError::Protocol {
                server: server_name.to_owned(),
                message:
                    "upstream JSON-RPC response must contain exactly one of 'result' or 'error'"
                        .to_owned(),
            });
        }

        if let Some(err_val) = obj.get("error") {
            let Some(err_obj) = err_val.as_object() else {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream JSON-RPC 'error' field must be an object".to_owned(),
                });
            };
            let Some(code) = err_obj.get("code").and_then(Value::as_i64) else {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream JSON-RPC 'error.code' must be an integer".to_owned(),
                });
            };
            let Some(message) = err_obj.get("message").and_then(Value::as_str) else {
                return Err(UpstreamError::Protocol {
                    server: server_name.to_owned(),
                    message: "upstream JSON-RPC 'error.message' must be a string".to_owned(),
                });
            };
            return Err(UpstreamError::RemoteError {
                server: server_name.to_owned(),
                code,
                message: message.to_owned(),
            });
        }

        return Ok(obj.get("result").cloned().unwrap_or(Value::Null));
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
    fn parses_mcp_servers_and_defaults_to_safe_env_allowlist() {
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
        assert!(!cfg.servers["demo"].inherit_env);
    }
}
