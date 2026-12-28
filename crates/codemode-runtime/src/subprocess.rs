use crate::{
    CodemodeRuntime, DispatchError, ExecutionLimits, ExecutionOutput, RuntimeError, ToolDispatcher,
};
use codemode_schema::{Catalog, ToolCallRequest, ToolCallResponse};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const MAX_IPC_LINE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
struct WorkerInit {
    catalog: Catalog,
    source: String,
    limits: ExecutionLimits,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WorkerMessage {
    ToolCall {
        server: String,
        tool: String,
        arguments: Value,
    },
    Done {
        output: ExecutionOutput,
    },
    Error {
        kind: String,
        message: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum HostMessage {
    ToolResult {
        ok: bool,
        #[serde(default)]
        content: Value,
        #[serde(default)]
        is_error: bool,
        #[serde(default)]
        error: Option<String>,
    },
}

/// Executes snippets inside a fresh, killable, memory-limited child process.
///
/// Each invocation spawns `worker_exe __worker` with a cleared environment,
/// applies an OS virtual-memory cap (`RLIMIT_AS` on Unix), enforces a hard
/// wall-clock deadline by killing the child process on timeout, and proxies
/// `ToolDispatcher` calls over newline-delimited JSON pipes.
#[derive(Debug, Clone)]
pub struct SubprocessExecutor {
    worker_exe: PathBuf,
}

impl SubprocessExecutor {
    #[must_use]
    pub fn new(worker_exe: PathBuf) -> Self {
        Self { worker_exe }
    }

    #[must_use]
    pub fn worker_exe(&self) -> &Path {
        &self.worker_exe
    }

    /// Executes `source` in an isolated child process with hard timeout and
    /// OS memory limits.
    pub fn execute(
        &self,
        catalog: &Catalog,
        dispatcher: &Arc<dyn ToolDispatcher>,
        limits: &ExecutionLimits,
        source: &str,
    ) -> Result<ExecutionOutput, RuntimeError> {
        catalog.validate()?;

        let started_at = Instant::now();
        let deadline = started_at + Duration::from_millis(limits.max_wall_time_ms);

        let mut child = Command::new(&self.worker_exe)
            .arg("__worker")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| RuntimeError::Sandbox(format!("failed to spawn sandbox worker: {e}")))?;

        let mut child_stdin = child.stdin.take().ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            RuntimeError::Sandbox("sandbox worker stdin pipe unavailable".to_owned())
        })?;
        let child_stdout = child.stdout.take().ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            RuntimeError::Sandbox("sandbox worker stdout pipe unavailable".to_owned())
        })?;

        let init_payload = serde_json::to_string(&WorkerInit {
            catalog: catalog.clone(),
            source: source.to_owned(),
            limits: limits.clone(),
        })
        .map_err(|e| {
            let _ = child.kill();
            let _ = child.wait();
            RuntimeError::Serialisation(e.to_string())
        })?;

        if let Err(err) = writeln!(child_stdin, "{init_payload}").and_then(|()| child_stdin.flush())
        {
            let _ = child.kill();
            let _ = child.wait();
            return Err(RuntimeError::Sandbox(format!(
                "failed to send init payload to sandbox worker: {err}"
            )));
        }

        let (tx, rx) = mpsc::channel::<Result<Option<String>, io::Error>>();
        thread::spawn(move || {
            let mut reader = BufReader::new(child_stdout);
            loop {
                match read_bounded_ipc_line(&mut reader, MAX_IPC_LINE_BYTES) {
                    Ok(Some(line)) => {
                        if tx.send(Ok(Some(line))).is_err() {
                            break;
                        }
                    }
                    Ok(None) => {
                        let _ = tx.send(Ok(None));
                        break;
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err));
                        break;
                    }
                }
            }
        });

        loop {
            let now = Instant::now();
            if now >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(RuntimeError::Timeout {
                    limit_ms: limits.max_wall_time_ms,
                });
            }
            let remaining = deadline.saturating_duration_since(now);

            let line = match rx.recv_timeout(remaining) {
                Ok(Ok(Some(line))) => line,
                Ok(Ok(None)) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    let status = child.wait().ok();
                    return Err(RuntimeError::Sandbox(format!(
                        "sandbox worker terminated unexpectedly ({})",
                        status
                            .map(|s| s.to_string())
                            .unwrap_or_else(|| "unknown status".to_owned())
                    )));
                }
                Ok(Err(err)) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(RuntimeError::Sandbox(format!(
                        "sandbox worker IPC read error: {err}"
                    )));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(RuntimeError::Timeout {
                        limit_ms: limits.max_wall_time_ms,
                    });
                }
            };

            let msg: WorkerMessage = serde_json::from_str(&line).map_err(|e| {
                let _ = child.kill();
                let _ = child.wait();
                RuntimeError::Sandbox(format!("invalid message from sandbox worker: {e}"))
            })?;

            match msg {
                WorkerMessage::ToolCall {
                    server,
                    tool,
                    arguments,
                } => {
                    let now = Instant::now();
                    if now >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(RuntimeError::Timeout {
                            limit_ms: limits.max_wall_time_ms,
                        });
                    }
                    let call_remaining = deadline.saturating_duration_since(now);
                    let host_msg = match dispatcher.call_with_deadline(
                        ToolCallRequest {
                            server,
                            tool,
                            arguments,
                        },
                        Some(call_remaining),
                    ) {
                        Ok(resp) => HostMessage::ToolResult {
                            ok: true,
                            content: resp.content,
                            is_error: resp.is_error,
                            error: None,
                        },
                        Err(DispatchError::Timeout { .. }) => {
                            let _ = child.kill();
                            let _ = child.wait();
                            return Err(RuntimeError::Timeout {
                                limit_ms: limits.max_wall_time_ms,
                            });
                        }
                        Err(err) => HostMessage::ToolResult {
                            ok: false,
                            content: Value::Null,
                            is_error: true,
                            error: Some(err.to_string()),
                        },
                    };
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(RuntimeError::Timeout {
                            limit_ms: limits.max_wall_time_ms,
                        });
                    }
                    let encoded = serde_json::to_string(&host_msg)
                        .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
                    if let Err(err) =
                        writeln!(child_stdin, "{encoded}").and_then(|()| child_stdin.flush())
                    {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(RuntimeError::Sandbox(format!(
                            "failed to send tool result to sandbox worker: {err}"
                        )));
                    }
                }
                WorkerMessage::Done { output } => {
                    drop(child_stdin);
                    let _ = child.wait();
                    return Ok(output);
                }
                WorkerMessage::Error { kind, message } => {
                    drop(child_stdin);
                    let _ = child.wait();
                    return Err(map_worker_error(&kind, message, limits));
                }
            }
        }
    }
}

fn map_worker_error(kind: &str, message: String, limits: &ExecutionLimits) -> RuntimeError {
    match kind {
        "timeout" => RuntimeError::Timeout {
            limit_ms: limits.max_wall_time_ms,
        },
        "output_too_large" => RuntimeError::OutputTooLarge {
            actual_bytes: limits.max_output_bytes.saturating_add(1),
            limit_bytes: limits.max_output_bytes,
        },
        "serialisation" => RuntimeError::Serialisation(message),
        "sandbox" => RuntimeError::Sandbox(message),
        _ => RuntimeError::Script(message),
    }
}

struct PipeDispatcher {
    stdin: Mutex<BufReader<io::Stdin>>,
    stdout: Mutex<io::Stdout>,
}

impl ToolDispatcher for PipeDispatcher {
    fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError> {
        let msg = WorkerMessage::ToolCall {
            server: request.server,
            tool: request.tool,
            arguments: request.arguments,
        };
        let encoded =
            serde_json::to_string(&msg).map_err(|e| DispatchError::Transport(e.to_string()))?;

        {
            let mut out = self
                .stdout
                .lock()
                .map_err(|_| DispatchError::Transport("worker stdout lock poisoned".to_owned()))?;
            writeln!(out, "{encoded}").map_err(|e| DispatchError::Transport(e.to_string()))?;
            out.flush()
                .map_err(|e| DispatchError::Transport(e.to_string()))?;
        }

        let reply_line = {
            let mut reader = self
                .stdin
                .lock()
                .map_err(|_| DispatchError::Transport("worker stdin lock poisoned".to_owned()))?;
            read_bounded_ipc_line(&mut *reader, MAX_IPC_LINE_BYTES)
                .map_err(|e| DispatchError::Transport(e.to_string()))?
                .ok_or_else(|| {
                    DispatchError::Transport("host closed pipe during tool call".to_owned())
                })?
        };

        let host_msg: HostMessage = serde_json::from_str(&reply_line)
            .map_err(|e| DispatchError::Transport(format!("invalid host response: {e}")))?;

        match host_msg {
            HostMessage::ToolResult {
                ok: true,
                content,
                is_error,
                ..
            } => Ok(ToolCallResponse { content, is_error }),
            HostMessage::ToolResult {
                ok: false, error, ..
            } => Err(DispatchError::Transport(
                error.unwrap_or_else(|| "host tool call failed".to_owned()),
            )),
        }
    }
}

/// Entrypoint for the isolated child sandbox worker (`agent-codemode __worker`).
pub fn run_worker_stdio() -> Result<(), String> {
    let mut reader = BufReader::new(io::stdin());
    let Some(init_line) = read_bounded_ipc_line(&mut reader, MAX_IPC_LINE_BYTES)
        .map_err(|e| format!("failed to read worker init: {e}"))?
    else {
        return Err("missing worker init payload".to_owned());
    };

    let init: WorkerInit = serde_json::from_str(&init_line)
        .map_err(|e| format!("invalid worker init payload: {e}"))?;

    apply_memory_limit(init.limits.max_memory_bytes)?;

    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(PipeDispatcher {
        stdin: Mutex::new(reader),
        stdout: Mutex::new(io::stdout()),
    });

    let msg = match CodemodeRuntime::new(init.catalog, dispatcher, init.limits) {
        Ok(runtime) => match runtime.execute(&init.source) {
            Ok(output) => WorkerMessage::Done { output },
            Err(err) => WorkerMessage::Error {
                kind: error_kind(&err).to_owned(),
                message: err.to_string(),
            },
        },
        Err(err) => WorkerMessage::Error {
            kind: error_kind(&err).to_owned(),
            message: err.to_string(),
        },
    };

    let encoded = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
    let mut stdout = io::stdout();
    writeln!(stdout, "{encoded}").map_err(|e| e.to_string())?;
    stdout.flush().map_err(|e| e.to_string())?;
    Ok(())
}

fn error_kind(err: &RuntimeError) -> &'static str {
    match err {
        RuntimeError::Timeout { .. } => "timeout",
        RuntimeError::OutputTooLarge { .. } => "output_too_large",
        RuntimeError::Serialisation(_) => "serialisation",
        RuntimeError::Sandbox(_) => "sandbox",
        _ => "script",
    }
}

#[cfg(unix)]
fn apply_memory_limit(max_memory_bytes: u64) -> Result<(), String> {
    if max_memory_bytes == 0 {
        return Ok(());
    }
    rlimit::Resource::AS
        .set(max_memory_bytes, max_memory_bytes)
        .map_err(|e| format!("failed to apply RLIMIT_AS ({max_memory_bytes} bytes): {e}"))
}

#[cfg(not(unix))]
fn apply_memory_limit(_max_memory_bytes: u64) -> Result<(), String> {
    Ok(())
}

fn read_bounded_ipc_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, io::Error> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(newline_pos) > max_bytes {
                reader.consume(newline_pos + 1);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "IPC line exceeds maximum length",
                ));
            }
            buf.extend_from_slice(&available[..newline_pos]);
            reader.consume(newline_pos + 1);
            break;
        }
        let len = available.len();
        if buf.len().saturating_add(len) > max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "IPC line exceeds maximum length",
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(len);
    }

    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    String::from_utf8(buf).map(Some).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "IPC line contained invalid UTF-8",
        )
    })
}
