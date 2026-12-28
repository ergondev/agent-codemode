use crate::{
    CodemodeRuntime, DispatchError, ExecutionLimits, ExecutionOutput, RuntimeError, ToolDispatcher,
};
use codemode_schema::{Catalog, ToolCallRequest, ToolCallResponse};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const MAX_IPC_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_DEADLINE_MS: u64 = 24 * 60 * 60 * 1_000;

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
        call_id: u64,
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
        call_id: u64,
        ok: bool,
        #[serde(default)]
        content: Value,
        #[serde(default)]
        is_error: bool,
        #[serde(default)]
        error: Option<String>,
    },
}

/// Dedicated bounded writer thread so pipe writes never block past the execution deadline.
struct BoundedPipeWriter {
    req_tx: Option<mpsc::SyncSender<String>>,
    ack_rx: mpsc::Receiver<io::Result<()>>,
}

impl BoundedPipeWriter {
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
        line: String,
        deadline: Instant,
        limit_ms: u64,
    ) -> Result<(), RuntimeError> {
        let now = Instant::now();
        if now >= deadline {
            return Err(RuntimeError::Timeout { limit_ms });
        }
        let Some(tx) = self.req_tx.as_ref() else {
            return Err(RuntimeError::Sandbox(
                "sandbox worker stdin writer is closed".to_owned(),
            ));
        };
        tx.send(line).map_err(|_| {
            RuntimeError::Sandbox("sandbox worker stdin writer exited unexpectedly".to_owned())
        })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        match self.ack_rx.recv_timeout(remaining) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(RuntimeError::Sandbox(format!(
                "failed to write to sandbox worker stdin: {err}"
            ))),
            Err(mpsc::RecvTimeoutError::Timeout) => Err(RuntimeError::Timeout { limit_ms }),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(RuntimeError::Sandbox(
                "sandbox worker stdin writer disconnected".to_owned(),
            )),
        }
    }

    fn close(&mut self) {
        self.req_tx.take();
    }
}

fn kill_and_wait(child: &mut Child, writer: &mut BoundedPipeWriter) {
    writer.close();
    let _ = child.kill();
    let _ = child.wait();
}

fn compute_deadline(started_at: Instant, limit_ms: u64) -> Instant {
    let clamped_ms = limit_ms.min(MAX_DEADLINE_MS);
    started_at
        .checked_add(Duration::from_millis(clamped_ms))
        .unwrap_or(started_at + Duration::from_secs(3_600))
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
        let deadline = compute_deadline(started_at, limits.max_wall_time_ms);

        let init_payload = serde_json::to_string(&WorkerInit {
            catalog: catalog.clone(),
            source: source.to_owned(),
            limits: limits.clone(),
        })
        .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;

        if init_payload.len() > MAX_IPC_LINE_BYTES {
            return Err(RuntimeError::Sandbox(format!(
                "worker init payload ({} bytes) exceeds IPC limit of {} bytes",
                init_payload.len(),
                MAX_IPC_LINE_BYTES
            )));
        }

        let mut child = Command::new(&self.worker_exe)
            .arg("__worker")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| RuntimeError::Sandbox(format!("failed to spawn sandbox worker: {e}")))?;

        let child_stdin = child.stdin.take().ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            RuntimeError::Sandbox("sandbox worker stdin pipe unavailable".to_owned())
        })?;
        let child_stdout = child.stdout.take().ok_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            RuntimeError::Sandbox("sandbox worker stdout pipe unavailable".to_owned())
        })?;

        let mut writer = BoundedPipeWriter::spawn(child_stdin);

        let (tx, rx) = mpsc::sync_channel::<Result<Option<String>, io::Error>>(8);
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

        if let Err(err) = writer.write_line_until(init_payload, deadline, limits.max_wall_time_ms) {
            kill_and_wait(&mut child, &mut writer);
            return Err(err);
        }

        loop {
            let now = Instant::now();
            if now >= deadline {
                kill_and_wait(&mut child, &mut writer);
                return Err(RuntimeError::Timeout {
                    limit_ms: limits.max_wall_time_ms,
                });
            }
            let remaining = deadline.saturating_duration_since(now);

            let line = match rx.recv_timeout(remaining) {
                Ok(Ok(Some(line))) => line,
                Ok(Ok(None)) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    writer.close();
                    let status = child.wait().ok();
                    return Err(RuntimeError::Sandbox(format!(
                        "sandbox worker terminated unexpectedly ({})",
                        status
                            .map(|s| s.to_string())
                            .unwrap_or_else(|| "unknown status".to_owned())
                    )));
                }
                Ok(Err(err)) => {
                    kill_and_wait(&mut child, &mut writer);
                    return Err(RuntimeError::Sandbox(format!(
                        "sandbox worker IPC read error: {err}"
                    )));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    kill_and_wait(&mut child, &mut writer);
                    return Err(RuntimeError::Timeout {
                        limit_ms: limits.max_wall_time_ms,
                    });
                }
            };

            let msg: WorkerMessage = serde_json::from_str(&line).map_err(|e| {
                kill_and_wait(&mut child, &mut writer);
                RuntimeError::Sandbox(format!("invalid message from sandbox worker: {e}"))
            })?;

            match msg {
                WorkerMessage::ToolCall {
                    call_id,
                    server,
                    tool,
                    arguments,
                } => {
                    let now = Instant::now();
                    if now >= deadline {
                        kill_and_wait(&mut child, &mut writer);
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
                            call_id,
                            ok: true,
                            content: resp.content,
                            is_error: resp.is_error,
                            error: None,
                        },
                        Err(DispatchError::Timeout { .. }) => {
                            kill_and_wait(&mut child, &mut writer);
                            return Err(RuntimeError::Timeout {
                                limit_ms: limits.max_wall_time_ms,
                            });
                        }
                        Err(err) => HostMessage::ToolResult {
                            call_id,
                            ok: false,
                            content: Value::Null,
                            is_error: true,
                            error: Some(err.to_string()),
                        },
                    };
                    if Instant::now() >= deadline {
                        kill_and_wait(&mut child, &mut writer);
                        return Err(RuntimeError::Timeout {
                            limit_ms: limits.max_wall_time_ms,
                        });
                    }

                    let mut encoded = match serde_json::to_string(&host_msg) {
                        Ok(s) => s,
                        Err(e) => {
                            kill_and_wait(&mut child, &mut writer);
                            return Err(RuntimeError::Serialisation(e.to_string()));
                        }
                    };
                    if encoded.len() > MAX_IPC_LINE_BYTES {
                        let fallback = HostMessage::ToolResult {
                            call_id,
                            ok: false,
                            content: Value::Null,
                            is_error: true,
                            error: Some(format!(
                                "tool response ({} bytes) exceeds IPC limit of {} bytes",
                                encoded.len(),
                                MAX_IPC_LINE_BYTES
                            )),
                        };
                        encoded = match serde_json::to_string(&fallback) {
                            Ok(s) => s,
                            Err(e) => {
                                kill_and_wait(&mut child, &mut writer);
                                return Err(RuntimeError::Serialisation(e.to_string()));
                            }
                        };
                    }

                    if let Err(err) =
                        writer.write_line_until(encoded, deadline, limits.max_wall_time_ms)
                    {
                        kill_and_wait(&mut child, &mut writer);
                        return Err(err);
                    }
                }
                WorkerMessage::Done { output } => {
                    writer.close();
                    let _ = child.wait();
                    return Ok(output);
                }
                WorkerMessage::Error { kind, message } => {
                    writer.close();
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

struct PipeState {
    reader: BufReader<io::Stdin>,
    stdout: io::Stdout,
    next_call_id: u64,
    desynced: bool,
}

struct PipeDispatcher {
    state: Mutex<PipeState>,
}

impl ToolDispatcher for PipeDispatcher {
    fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| DispatchError::Transport("worker IPC lock poisoned".to_owned()))?;
        if guard.desynced {
            return Err(DispatchError::Transport(
                "worker IPC stream is closed after a framing error".to_owned(),
            ));
        }

        let call_id = guard.next_call_id;
        guard.next_call_id = guard.next_call_id.saturating_add(1);

        let msg = WorkerMessage::ToolCall {
            call_id,
            server: request.server,
            tool: request.tool,
            arguments: request.arguments,
        };
        let encoded =
            serde_json::to_string(&msg).map_err(|e| DispatchError::Transport(e.to_string()))?;
        if encoded.len() > MAX_IPC_LINE_BYTES {
            return Err(DispatchError::Transport(format!(
                "tool call arguments ({} bytes) exceed IPC limit of {} bytes",
                encoded.len(),
                MAX_IPC_LINE_BYTES
            )));
        }

        if let Err(err) = writeln!(guard.stdout, "{encoded}").and_then(|()| guard.stdout.flush()) {
            guard.desynced = true;
            return Err(DispatchError::Transport(err.to_string()));
        }

        let reply_line = match read_bounded_ipc_line(&mut guard.reader, MAX_IPC_LINE_BYTES) {
            Ok(Some(line)) => line,
            Ok(None) => {
                guard.desynced = true;
                return Err(DispatchError::Transport(
                    "host closed pipe during tool call".to_owned(),
                ));
            }
            Err(err) => {
                guard.desynced = true;
                return Err(DispatchError::Transport(err.to_string()));
            }
        };

        let host_msg: HostMessage = match serde_json::from_str(&reply_line) {
            Ok(msg) => msg,
            Err(err) => {
                guard.desynced = true;
                return Err(DispatchError::Transport(format!(
                    "invalid host response: {err}"
                )));
            }
        };

        match host_msg {
            HostMessage::ToolResult {
                call_id: reply_id, ..
            } if reply_id != call_id => {
                guard.desynced = true;
                Err(DispatchError::Transport(format!(
                    "IPC call_id mismatch: expected {call_id}, got {reply_id}"
                )))
            }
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
        state: Mutex::new(PipeState {
            reader,
            stdout: io::stdout(),
            next_call_id: 1,
            desynced: false,
        }),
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
    let mut overflow = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if overflow {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "IPC line exceeds maximum length",
                ));
            }
            if buf.is_empty() {
                return Ok(None);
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "IPC line exceeds maximum length",
                ));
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
    String::from_utf8(buf).map(Some).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "IPC line contained invalid UTF-8",
        )
    })
}
