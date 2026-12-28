mod json_conv;
pub mod subprocess;
pub mod ts_strip;

use boa_engine::builtins::promise::PromiseState;
use boa_engine::module::IdleModuleLoader;
use boa_engine::object::ObjectInitializer;
use boa_engine::object::builtins::JsPromise;
use boa_engine::property::Attribute;
use boa_engine::{
    Context, JsArgs, JsError, JsNativeError, JsResult, JsString, JsValue, NativeFunction, Source,
};
use codemode_schema::{Catalog, SchemaError, ToolCallRequest, ToolCallResponse, to_ts_identifier};
use json_conv::{js_value_to_console_string, js_value_to_json, truncate_utf8};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use ts_strip::{
    DEFAULT_MAX_NESTING_DEPTH, DEFAULT_MAX_SOURCE_BYTES, TranspileError, TranspileLimits,
    transpile_snippet_with_limits,
};

/// Errors returned by a host `ToolDispatcher`.
#[derive(Debug, Error)]
pub enum DispatchError {
    #[error("unknown MCP server '{server}'")]
    UnknownServer { server: String },
    #[error("unknown MCP tool '{tool}' on server '{server}'")]
    UnknownTool { server: String, tool: String },
    #[error("tool call timed out after {limit_ms}ms")]
    Timeout { limit_ms: u64 },
    #[error("tool call failed: {0}")]
    Transport(String),
}

/// Host bridge invoked whenever sandboxed code calls `tools.<server>.<tool>(args)`.
///
/// The runtime validates server/tool existence plus top-level `input_schema`
/// `type`, `required`, and `additionalProperties: false` constraints before
/// calling `dispatch`. Upstream dispatchers remain responsible for full JSON
/// Schema validation and policy enforcement.
pub trait ToolDispatcher: Send + Sync {
    fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError>;

    /// Invokes a tool with an optional remaining wall-clock deadline.
    ///
    /// Dispatchers backed by live upstream transports should override this
    /// method to bound I/O waits to the remaining execution budget.
    fn call_with_deadline(
        &self,
        request: ToolCallRequest,
        _timeout: Option<Duration>,
    ) -> Result<ToolCallResponse, DispatchError> {
        self.call(request)
    }
}

/// Resource limits enforced on every sandboxed execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionLimits {
    /// Maximum UTF-8 byte length of the input TypeScript/JavaScript snippet.
    pub max_source_bytes: usize,
    /// Maximum nesting depth of brackets, parens, braces, and generic angles.
    pub max_nesting_depth: usize,
    /// Maximum loop iterations per loop before Boa aborts execution.
    pub max_loop_iterations: u64,
    /// Maximum call-stack recursion depth.
    pub max_recursion_depth: usize,
    /// Maximum wall-clock execution time in milliseconds.
    pub max_wall_time_ms: u64,
    /// Maximum number of host MCP tool calls permitted in one snippet.
    pub max_tool_calls: usize,
    /// Maximum number of captured `console.*` entries.
    pub max_console_entries: usize,
    /// Maximum UTF-8 byte length of a single `console.*` entry.
    pub max_console_entry_bytes: usize,
    /// Maximum combined UTF-8 byte length across all captured `console.*` entries.
    pub max_console_total_bytes: usize,
    /// Maximum UTF-8 byte length of the JSON-serialised return value.
    pub max_output_bytes: usize,
    /// Virtual memory cap (`RLIMIT_AS`, bytes) applied to subprocess workers on Unix.
    /// Set to `0` to disable `RLIMIT_AS`.
    pub max_memory_bytes: u64,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            max_source_bytes: DEFAULT_MAX_SOURCE_BYTES,
            max_nesting_depth: DEFAULT_MAX_NESTING_DEPTH,
            max_loop_iterations: 100_000,
            max_recursion_depth: 128,
            max_wall_time_ms: 15_000,
            max_tool_calls: 64,
            max_console_entries: 256,
            max_console_entry_bytes: 4 * 1024,
            max_console_total_bytes: 64 * 1024,
            max_output_bytes: 512 * 1024,
            max_memory_bytes: 512 * 1024 * 1024,
        }
    }
}

/// Captured `console` log message from sandboxed execution.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConsoleEntry {
    pub level: String,
    pub message: String,
}

/// Structured output returned after a sandboxed snippet finishes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecutionOutput {
    pub value: Value,
    pub console: Vec<ConsoleEntry>,
    pub tool_calls: usize,
    pub duration_ms: u64,
}

/// Errors raised during sandboxed execution.
#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error(transparent)]
    InvalidCatalog(#[from] SchemaError),
    #[error(transparent)]
    Transpile(#[from] TranspileError),
    #[error("JavaScript execution error: {0}")]
    Script(String),
    #[error("execution timed out after {limit_ms}ms")]
    Timeout { limit_ms: u64 },
    #[error("output size {actual_bytes} bytes exceeds limit of {limit_bytes} bytes")]
    OutputTooLarge {
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("failed to serialise return value: {0}")]
    Serialisation(String),
    #[error("sandbox execution error: {0}")]
    Sandbox(String),
}

struct SandboxState {
    catalog: Catalog,
    dispatcher: Arc<dyn ToolDispatcher>,
    limits: ExecutionLimits,
    started_at: Instant,
    tool_calls: usize,
    console: Vec<ConsoleEntry>,
    console_bytes: usize,
}

impl SandboxState {
    fn remaining_budget(&self) -> Result<Duration, String> {
        let limit = Duration::from_millis(self.limits.max_wall_time_ms);
        let elapsed = self.started_at.elapsed();
        if elapsed >= limit {
            return Err(format!(
                "execution timed out after {}ms",
                self.limits.max_wall_time_ms
            ));
        }
        Ok(limit.saturating_sub(elapsed))
    }

    fn check_deadline(&self) -> Result<(), String> {
        self.remaining_budget().map(|_| ())
    }

    fn record_console(&mut self, level: &str, message: String) {
        if self.console.len() >= self.limits.max_console_entries {
            return;
        }
        let remaining = self
            .limits
            .max_console_total_bytes
            .saturating_sub(self.console_bytes);
        if remaining == 0 {
            return;
        }
        let cap = self.limits.max_console_entry_bytes.min(remaining);
        let bounded = truncate_utf8(&message, cap);
        self.console_bytes = self.console_bytes.saturating_add(bounded.len());
        self.console.push(ConsoleEntry {
            level: level.to_owned(),
            message: bounded,
        });
    }

    fn dispatch_tool(
        &mut self,
        server: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<ToolCallResponse, String> {
        let remaining = self.remaining_budget()?;
        if self.tool_calls >= self.limits.max_tool_calls {
            return Err(format!(
                "tool call budget exceeded (max {} calls per run)",
                self.limits.max_tool_calls
            ));
        }
        if self.catalog.find_server(server).is_none() {
            return Err(format!("unknown MCP server '{server}'"));
        }
        let Some(tool_spec) = self.catalog.find_tool(server, tool) else {
            return Err(format!("unknown MCP tool '{tool}' on server '{server}'"));
        };
        validate_arguments_against_schema(&arguments, &tool_spec.input_schema)?;

        self.tool_calls += 1;
        let response = self
            .dispatcher
            .call_with_deadline(
                ToolCallRequest {
                    server: server.to_owned(),
                    tool: tool.to_owned(),
                    arguments,
                },
                Some(remaining),
            )
            .map_err(|err| err.to_string())?;
        self.check_deadline()?;
        Ok(response)
    }
}

fn validate_arguments_against_schema(arguments: &Value, schema: &Value) -> Result<(), String> {
    let Some(schema_obj) = schema.as_object() else {
        return Ok(());
    };
    if schema_obj.get("type").and_then(Value::as_str) == Some("object") && !arguments.is_object() {
        return Err("tool arguments must be a JSON object".to_owned());
    }
    let Some(arg_map) = arguments.as_object() else {
        return Ok(());
    };
    if let Some(required) = schema_obj.get("required").and_then(Value::as_array) {
        for req_key in required.iter().filter_map(Value::as_str) {
            if !arg_map.contains_key(req_key) {
                return Err(format!("missing required tool argument '{req_key}'"));
            }
        }
    }
    if schema_obj.get("additionalProperties") == Some(&Value::Bool(false))
        && let Some(props) = schema_obj.get("properties").and_then(Value::as_object)
    {
        for key in arg_map.keys() {
            if !props.contains_key(key) {
                return Err(format!("unexpected tool argument '{key}'"));
            }
        }
    }
    Ok(())
}

thread_local! {
    static ACTIVE_SANDBOX: RefCell<Option<Rc<RefCell<SandboxState>>>> = const { RefCell::new(None) };
}

struct SandboxScope {
    previous: Option<Rc<RefCell<SandboxState>>>,
}

impl SandboxScope {
    fn enter(state: Rc<RefCell<SandboxState>>) -> Self {
        let previous = ACTIVE_SANDBOX.with(|slot| slot.borrow_mut().replace(state));
        Self { previous }
    }
}

impl Drop for SandboxScope {
    fn drop(&mut self) {
        let prev = self.previous.take();
        ACTIVE_SANDBOX.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

/// Sandboxed TypeScript/JavaScript runtime with typed MCP bindings.
///
/// For untrusted snippets in long-lived servers, wrap execution in
/// [`subprocess::SubprocessExecutor`] so OS-level memory limits (`RLIMIT_AS`)
/// and hard wall-clock kills isolate every run.
pub struct CodemodeRuntime {
    catalog: Catalog,
    dispatcher: Arc<dyn ToolDispatcher>,
    limits: ExecutionLimits,
}

impl CodemodeRuntime {
    /// Creates a new runtime bound to `catalog` and `dispatcher`.
    pub fn new(
        catalog: Catalog,
        dispatcher: Arc<dyn ToolDispatcher>,
        limits: ExecutionLimits,
    ) -> Result<Self, RuntimeError> {
        catalog.validate()?;
        Ok(Self {
            catalog,
            dispatcher,
            limits,
        })
    }

    /// Transpiles and executes a TypeScript/JavaScript snippet inside a fresh
    /// sandboxed Boa context with module loading disabled.
    pub fn execute(&self, source: &str) -> Result<ExecutionOutput, RuntimeError> {
        let started_at = Instant::now();
        let js_code = transpile_snippet_with_limits(
            source,
            TranspileLimits {
                max_source_bytes: self.limits.max_source_bytes,
                max_nesting_depth: self.limits.max_nesting_depth,
            },
        )?;

        if started_at.elapsed() > Duration::from_millis(self.limits.max_wall_time_ms) {
            return Err(RuntimeError::Timeout {
                limit_ms: self.limits.max_wall_time_ms,
            });
        }

        let state = Rc::new(RefCell::new(SandboxState {
            catalog: self.catalog.clone(),
            dispatcher: Arc::clone(&self.dispatcher),
            limits: self.limits.clone(),
            started_at,
            tool_calls: 0,
            console: Vec::new(),
            console_bytes: 0,
        }));

        let _scope = SandboxScope::enter(Rc::clone(&state));
        let mut context = Context::builder()
            .module_loader(Rc::new(IdleModuleLoader))
            .build()
            .map_err(|e| RuntimeError::Sandbox(format!("failed to create JS context: {e}")))?;
        context
            .runtime_limits_mut()
            .set_loop_iteration_limit(self.limits.max_loop_iterations);
        context
            .runtime_limits_mut()
            .set_recursion_limit(self.limits.max_recursion_depth);

        install_console(&mut context).map_err(|e| RuntimeError::Script(e.to_string()))?;
        install_call_tool(&mut context).map_err(|e| RuntimeError::Script(e.to_string()))?;
        install_tools_namespace(&mut context, &self.catalog)
            .map_err(|e| RuntimeError::Script(e.to_string()))?;

        let eval_result = context
            .eval(Source::from_bytes(js_code.as_bytes()))
            .map_err(|e| RuntimeError::Script(e.to_string()))?;

        context
            .run_jobs()
            .map_err(|e| RuntimeError::Script(e.to_string()))?;

        if started_at.elapsed() > Duration::from_millis(self.limits.max_wall_time_ms) {
            return Err(RuntimeError::Timeout {
                limit_ms: self.limits.max_wall_time_ms,
            });
        }

        let resolved_val = extract_promise_result(eval_result, &mut context)?;
        let json_value =
            js_value_to_json(&resolved_val, &mut context, self.limits.max_output_bytes)?;

        let serialised = serde_json::to_vec(&json_value)
            .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
        let borrowed = state.borrow();
        let total_bytes = serialised.len().saturating_add(borrowed.console_bytes);
        if total_bytes > self.limits.max_output_bytes {
            return Err(RuntimeError::OutputTooLarge {
                actual_bytes: total_bytes,
                limit_bytes: self.limits.max_output_bytes,
            });
        }

        let duration_ms = u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(ExecutionOutput {
            value: json_value,
            console: borrowed.console.clone(),
            tool_calls: borrowed.tool_calls,
            duration_ms,
        })
    }
}

fn extract_promise_result(val: JsValue, context: &mut Context) -> Result<JsValue, RuntimeError> {
    let Some(obj) = val.as_object() else {
        return Ok(val);
    };
    let Ok(promise) = JsPromise::from_object(obj.clone()) else {
        return Ok(val);
    };
    match promise.state() {
        PromiseState::Fulfilled(v) => Ok(v),
        PromiseState::Rejected(reason) => {
            let msg = reason
                .to_string(context)
                .map(|s| s.to_std_string_escaped())
                .unwrap_or_else(|_| "promise rejected".to_owned());
            Err(RuntimeError::Script(msg))
        }
        PromiseState::Pending => Err(RuntimeError::Script(
            "top-level promise did not settle (unresolved async work)".to_owned(),
        )),
    }
}

fn get_sandbox_state() -> JsResult<Rc<RefCell<SandboxState>>> {
    ACTIVE_SANDBOX
        .with(|slot| slot.borrow().clone())
        .ok_or_else(|| {
            JsError::from_native(JsNativeError::error().with_message("sandbox state missing"))
        })
}

fn install_console(context: &mut Context) -> JsResult<()> {
    let mut init = ObjectInitializer::new(context);
    for level in ["log", "info", "warn", "error"] {
        let lvl = level.to_owned();
        let func = NativeFunction::from_copy_closure_with_captures(
            move |_this, args, level_name, ctx| {
                let state_ref = get_sandbox_state()?;
                let entry_cap = state_ref.borrow().limits.max_console_entry_bytes;
                let mut parts = Vec::with_capacity(args.len());
                let mut used = 0usize;
                for arg in args {
                    if used >= entry_cap {
                        break;
                    }
                    let part = js_value_to_console_string(arg, ctx, entry_cap - used);
                    used = used.saturating_add(part.len() + 1);
                    parts.push(part);
                }
                state_ref
                    .borrow_mut()
                    .record_console(level_name, parts.join(" "));
                Ok(JsValue::undefined())
            },
            lvl,
        );
        init.function(func, JsString::from(level), 0);
    }
    let console_obj = init.build();
    context.register_global_property(
        JsString::from("console"),
        console_obj,
        Attribute::READONLY,
    )?;
    Ok(())
}

fn invoke_and_wrap_promise(
    server: &str,
    tool: &str,
    args_val: Option<&JsValue>,
    context: &mut Context,
) -> JsResult<JsValue> {
    let state = get_sandbox_state()?;
    let max_arg_bytes = state.borrow().limits.max_output_bytes;
    let arguments = match args_val {
        None => Value::Object(serde_json::Map::new()),
        Some(v) if v.is_undefined() || v.is_null() => Value::Object(serde_json::Map::new()),
        Some(v) => js_value_to_json(v, context, max_arg_bytes).map_err(|e| {
            JsError::from_native(
                JsNativeError::typ()
                    .with_message(format!("tool arguments must be JSON-serialisable: {e}")),
            )
        })?,
    };

    let dispatch_result = state.borrow_mut().dispatch_tool(server, tool, arguments);
    let promise = match dispatch_result {
        Ok(resp) if !resp.is_error => {
            let js_val = JsValue::from_json(&resp.content, context)?;
            JsPromise::resolve(js_val, context)?
        }
        Ok(resp) => {
            let err_text = match resp.content.as_str() {
                Some(s) => s.to_owned(),
                None => resp.content.to_string(),
            };
            let err = JsError::from_native(JsNativeError::error().with_message(err_text));
            JsPromise::reject(err, context)?
        }
        Err(err_msg) => {
            let err = JsError::from_native(JsNativeError::error().with_message(err_msg));
            JsPromise::reject(err, context)?
        }
    };
    Ok(promise.into())
}

fn install_call_tool(context: &mut Context) -> JsResult<()> {
    let func = NativeFunction::from_copy_closure(|_this, args, ctx| {
        let server = args
            .get_or_undefined(0)
            .to_string(ctx)?
            .to_std_string_escaped();
        let tool = args
            .get_or_undefined(1)
            .to_string(ctx)?
            .to_std_string_escaped();
        invoke_and_wrap_promise(&server, &tool, args.get(2), ctx)
    });
    context.register_global_builtin_callable(JsString::from("callTool"), 3, func)?;
    Ok(())
}

fn install_tools_namespace(context: &mut Context, catalog: &Catalog) -> JsResult<()> {
    let mut root_init = ObjectInitializer::new(context);

    for server in &catalog.servers {
        let server_ident = to_ts_identifier(&server.name);
        let server_obj = {
            let mut server_init = ObjectInitializer::new(root_init.context());
            for tool in &server.tools {
                let tool_ident = to_ts_identifier(&tool.name);
                let captures = (server.name.clone(), tool.name.clone());
                let func = NativeFunction::from_copy_closure_with_captures(
                    |_this, args, (srv, tl), ctx| {
                        invoke_and_wrap_promise(srv, tl, args.first(), ctx)
                    },
                    captures,
                );
                server_init.function(func, JsString::from(tool_ident), 1);
            }
            server_init.build()
        };
        root_init.property(
            JsString::from(server_ident),
            server_obj,
            Attribute::READONLY | Attribute::ENUMERABLE,
        );
    }

    let tools_obj = root_init.build();
    context.register_global_property(JsString::from("tools"), tools_obj, Attribute::READONLY)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use codemode_schema::{ServerSpec, ToolSpec};
    use serde_json::json;

    struct StaticDispatcher;

    impl ToolDispatcher for StaticDispatcher {
        fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError> {
            match (request.server.as_str(), request.tool.as_str()) {
                ("momento", "list_issues") => Ok(ToolCallResponse {
                    content: json!([
                        { "id": "mo-1", "status": "open", "points": 3 },
                        { "id": "mo-2", "status": "done", "points": 5 },
                        { "id": "mo-3", "status": "open", "points": 8 }
                    ]),
                    is_error: false,
                }),
                ("momento", "get_owner") => {
                    let id = request
                        .arguments
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    Ok(ToolCallResponse {
                        content: json!({ "id": id, "owner": format!("owner-{id}") }),
                        is_error: false,
                    })
                }
                _ => Err(DispatchError::UnknownTool {
                    server: request.server,
                    tool: request.tool,
                }),
            }
        }
    }

    fn sample_catalog() -> Catalog {
        Catalog::new(vec![ServerSpec {
            name: "momento".into(),
            description: Some("Momento board".into()),
            tools: vec![
                ToolSpec {
                    name: "list_issues".into(),
                    description: None,
                    input_schema: json!({ "type": "object" }),
                    output_schema: None,
                },
                ToolSpec {
                    name: "get_owner".into(),
                    description: None,
                    input_schema: json!({
                        "type": "object",
                        "required": ["id"],
                        "properties": { "id": { "type": "string" } },
                        "additionalProperties": false
                    }),
                    output_schema: None,
                },
            ],
        }])
    }

    #[test]
    fn executes_typed_fanout_and_aggregation_in_one_call() {
        let rt = CodemodeRuntime::new(
            sample_catalog(),
            Arc::new(StaticDispatcher),
            ExecutionLimits::default(),
        )
        .ok()
        .unwrap_or_else(|| unreachable!());

        let ts = r#"
            interface Issue { id: string; status: string; points: number; }
            const issues = (await tools.momento.listIssues({})) as Issue[];
            const open = issues.filter((i: Issue) => i.status === "open");
            const enriched = await Promise.all(
                open.map(async (i: Issue) => {
                    const meta = (await tools.momento.getOwner({ id: i.id })) as { owner: string };
                    return { id: i.id, points: i.points, owner: meta.owner };
                })
            );
            console.log("enriched count:", enriched.length);
            return {
                openCount: enriched.length,
                totalPoints: enriched.reduce((s, x) => s + x.points, 0),
                owners: enriched.map((x) => x.owner)
            };
        "#;

        let out = rt.execute(ts).ok().unwrap_or_else(|| unreachable!());
        assert_eq!(out.tool_calls, 3);
        assert_eq!(out.value["openCount"], json!(2));
        assert_eq!(out.value["totalPoints"], json!(11));
        assert_eq!(out.value["owners"], json!(["owner-mo-1", "owner-mo-3"]));
        assert_eq!(out.console.len(), 1);
        assert_eq!(out.console[0].message, "enriched count: 2");
    }

    #[test]
    fn blocks_dynamic_import_of_host_files_with_bare_specifiers() {
        let rt = CodemodeRuntime::new(
            sample_catalog(),
            Arc::new(StaticDispatcher),
            ExecutionLimits::default(),
        )
        .ok()
        .unwrap_or_else(|| unreachable!());

        // Use bare specifiers (not `./`) so we test the actual IdleModuleLoader path.
        let existing_err = rt.execute(r#"return await import("Cargo.toml");"#).err();
        let missing_err = rt
            .execute(r#"return await import("definitely-missing-file.mjs");"#)
            .err();
        assert!(matches!(existing_err, Some(RuntimeError::Script(_))));
        assert!(matches!(missing_err, Some(RuntimeError::Script(_))));
        // Both existing and missing files must fail identically without leaking existence or content.
        assert_eq!(
            existing_err.map(|e| e.to_string()),
            missing_err.map(|e| e.to_string())
        );
    }

    #[test]
    fn handles_undefined_cyclic_objects_and_sparse_arrays_without_panicking() {
        let rt = CodemodeRuntime::new(
            sample_catalog(),
            Arc::new(StaticDispatcher),
            ExecutionLimits::default(),
        )
        .ok()
        .unwrap_or_else(|| unreachable!());

        // Undefined in object, console, and tool arguments must not panic.
        let out = rt
            .execute(
                r#"
                console.log(undefined, { a: undefined, b: 1 });
                const r = await tools.momento.listIssues({ extra: undefined });
                return { a: undefined, b: 2, count: r.length };
            "#,
            )
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert_eq!(out.value, json!({ "b": 2, "count": 3 }));
        assert_eq!(out.console[0].message, "undefined {\"b\":1}");

        // Cyclic object returns clean Serialisation error.
        let cyclic_err = rt.execute("let o: any = {}; o.self = o; return o;").err();
        assert!(matches!(cyclic_err, Some(RuntimeError::Serialisation(_))));

        // Huge sparse array is rejected before allocation.
        let sparse_err = rt
            .execute("let a: any[] = []; a.length = 4294967295; return a;")
            .err();
        assert!(matches!(
            sparse_err,
            Some(RuntimeError::OutputTooLarge { .. })
        ));
    }

    #[test]
    fn caps_console_output_bytes() {
        let limits = ExecutionLimits {
            max_console_entry_bytes: 32,
            max_console_total_bytes: 64,
            ..ExecutionLimits::default()
        };
        let rt = CodemodeRuntime::new(sample_catalog(), Arc::new(StaticDispatcher), limits)
            .ok()
            .unwrap_or_else(|| unreachable!());

        let out = rt
            .execute(
                r#"
                for (let i = 0; i < 50; i++) {
                    console.log("x".repeat(1024));
                }
                return { ok: true };
            "#,
            )
            .ok()
            .unwrap_or_else(|| unreachable!());
        let total_console_bytes: usize = out.console.iter().map(|c| c.message.len()).sum();
        assert!(total_console_bytes <= 64);
    }

    #[test]
    fn validates_required_and_unexpected_tool_arguments() {
        let rt = CodemodeRuntime::new(
            sample_catalog(),
            Arc::new(StaticDispatcher),
            ExecutionLimits::default(),
        )
        .ok()
        .unwrap_or_else(|| unreachable!());

        let missing = rt.execute("return await tools.momento.getOwner({});").err();
        assert!(
            matches!(missing, Some(RuntimeError::Script(msg)) if msg.contains("missing required"))
        );

        let extra = rt
            .execute(r#"return await tools.momento.getOwner({ id: "mo-1", bogus: true });"#)
            .err();
        assert!(
            matches!(extra, Some(RuntimeError::Script(msg)) if msg.contains("unexpected tool argument"))
        );
    }

    #[test]
    fn aborts_infinite_loops_via_runtime_limits() {
        let limits = ExecutionLimits {
            max_loop_iterations: 500,
            ..ExecutionLimits::default()
        };
        let rt = CodemodeRuntime::new(sample_catalog(), Arc::new(StaticDispatcher), limits)
            .ok()
            .unwrap_or_else(|| unreachable!());

        let err = rt.execute("while (true) {}").err();
        assert!(matches!(err, Some(RuntimeError::Script(_))));
    }

    #[test]
    fn enforces_tool_call_budget() {
        let limits = ExecutionLimits {
            max_tool_calls: 1,
            ..ExecutionLimits::default()
        };
        let rt = CodemodeRuntime::new(sample_catalog(), Arc::new(StaticDispatcher), limits)
            .ok()
            .unwrap_or_else(|| unreachable!());

        let code = r#"
            await tools.momento.listIssues({});
            await tools.momento.listIssues({});
        "#;
        let err = rt.execute(code).err();
        assert!(matches!(err, Some(RuntimeError::Script(msg)) if msg.contains("budget exceeded")));
    }

    #[test]
    fn denies_host_globals_like_process_and_require() {
        let rt = CodemodeRuntime::new(
            sample_catalog(),
            Arc::new(StaticDispatcher),
            ExecutionLimits::default(),
        )
        .ok()
        .unwrap_or_else(|| unreachable!());

        let out = rt
            .execute(
                r#"return {
                    hasProcess: typeof process !== "undefined",
                    hasRequire: typeof require !== "undefined",
                    hasFetch: typeof fetch !== "undefined"
                };"#,
            )
            .ok()
            .unwrap_or_else(|| unreachable!());

        assert_eq!(
            out.value,
            json!({ "hasProcess": false, "hasRequire": false, "hasFetch": false })
        );
    }
}
