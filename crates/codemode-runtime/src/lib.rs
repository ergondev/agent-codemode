pub mod ts_strip;

use boa_engine::builtins::promise::PromiseState;
use boa_engine::object::ObjectInitializer;
use boa_engine::object::builtins::JsPromise;
use boa_engine::property::Attribute;
use boa_engine::{
    Context, JsArgs, JsError, JsNativeError, JsResult, JsString, JsValue, NativeFunction, Source,
};
use codemode_schema::{Catalog, SchemaError, ToolCallRequest, ToolCallResponse, to_ts_identifier};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use ts_strip::{TranspileError, transpile_snippet};

/// Errors returned by a host `ToolDispatcher`.
#[derive(Debug, Error)]
pub enum DispatchError {
    #[error("unknown MCP server '{server}'")]
    UnknownServer { server: String },
    #[error("unknown MCP tool '{tool}' on server '{server}'")]
    UnknownTool { server: String, tool: String },
    #[error("tool call failed: {0}")]
    Transport(String),
}

/// Host bridge invoked whenever sandboxed code calls `tools.<server>.<tool>(args)`.
pub trait ToolDispatcher: Send + Sync {
    fn call(&self, request: ToolCallRequest) -> Result<ToolCallResponse, DispatchError>;
}

/// Resource limits enforced on every sandboxed execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionLimits {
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
    /// Maximum UTF-8 byte length of the JSON-serialised return value.
    pub max_output_bytes: usize,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            max_loop_iterations: 100_000,
            max_recursion_depth: 128,
            max_wall_time_ms: 15_000,
            max_tool_calls: 64,
            max_console_entries: 256,
            max_output_bytes: 512 * 1024,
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
}

struct SandboxState {
    catalog: Catalog,
    dispatcher: Arc<dyn ToolDispatcher>,
    limits: ExecutionLimits,
    started_at: Instant,
    tool_calls: usize,
    console: Vec<ConsoleEntry>,
}

impl SandboxState {
    fn check_deadline(&self) -> Result<(), String> {
        let elapsed = self.started_at.elapsed();
        if elapsed > Duration::from_millis(self.limits.max_wall_time_ms) {
            return Err(format!(
                "execution timed out after {}ms",
                self.limits.max_wall_time_ms
            ));
        }
        Ok(())
    }

    fn record_console(&mut self, level: &str, message: String) {
        if self.console.len() < self.limits.max_console_entries {
            self.console.push(ConsoleEntry {
                level: level.to_owned(),
                message,
            });
        }
    }

    fn dispatch_tool(
        &mut self,
        server: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<ToolCallResponse, String> {
        self.check_deadline()?;
        if self.tool_calls >= self.limits.max_tool_calls {
            return Err(format!(
                "tool call budget exceeded (max {} calls per run)",
                self.limits.max_tool_calls
            ));
        }
        if self.catalog.find_server(server).is_none() {
            return Err(format!("unknown MCP server '{server}'"));
        }
        if self.catalog.find_tool(server, tool).is_none() {
            return Err(format!("unknown MCP tool '{tool}' on server '{server}'"));
        }
        self.tool_calls += 1;
        let response = self
            .dispatcher
            .call(ToolCallRequest {
                server: server.to_owned(),
                tool: tool.to_owned(),
                arguments,
            })
            .map_err(|err| err.to_string())?;
        self.check_deadline()?;
        Ok(response)
    }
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

/// Sandboxed in-process TypeScript/JavaScript runtime with typed MCP bindings.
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
    /// sandboxed Boa context.
    pub fn execute(&self, source: &str) -> Result<ExecutionOutput, RuntimeError> {
        let js_code = transpile_snippet(source)?;
        let started_at = Instant::now();

        let state = Rc::new(RefCell::new(SandboxState {
            catalog: self.catalog.clone(),
            dispatcher: Arc::clone(&self.dispatcher),
            limits: self.limits.clone(),
            started_at,
            tool_calls: 0,
            console: Vec::new(),
        }));

        let _scope = SandboxScope::enter(Rc::clone(&state));
        let mut context = Context::default();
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

        context.run_jobs();

        if started_at.elapsed() > Duration::from_millis(self.limits.max_wall_time_ms) {
            return Err(RuntimeError::Timeout {
                limit_ms: self.limits.max_wall_time_ms,
            });
        }

        let resolved_val = extract_promise_result(eval_result, &mut context)?;
        let json_value = js_to_json(&resolved_val, &mut context)?;

        let serialised = serde_json::to_vec(&json_value)
            .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
        if serialised.len() > self.limits.max_output_bytes {
            return Err(RuntimeError::OutputTooLarge {
                actual_bytes: serialised.len(),
                limit_bytes: self.limits.max_output_bytes,
            });
        }

        let borrowed = state.borrow();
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

fn js_to_json(val: &JsValue, context: &mut Context) -> Result<Value, RuntimeError> {
    if val.is_undefined() || val.is_null() {
        return Ok(Value::Null);
    }
    val.to_json(context)
        .map_err(|e| RuntimeError::Serialisation(e.to_string()))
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
                let mut parts = Vec::with_capacity(args.len());
                for arg in args {
                    if let Ok(json_val) = arg.to_json(ctx) {
                        if let Some(s) = json_val.as_str() {
                            parts.push(s.to_owned());
                        } else {
                            parts.push(json_val.to_string());
                        }
                    } else if let Ok(s) = arg.to_string(ctx) {
                        parts.push(s.to_std_string_escaped());
                    }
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
    let arguments = match args_val {
        None => Value::Object(serde_json::Map::new()),
        Some(v) if v.is_undefined() || v.is_null() => Value::Object(serde_json::Map::new()),
        Some(v) => v.to_json(context).map_err(|e| {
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
            JsPromise::resolve(js_val, context)
        }
        Ok(resp) => {
            let err_text = match resp.content.as_str() {
                Some(s) => s.to_owned(),
                None => resp.content.to_string(),
            };
            let err = JsError::from_native(JsNativeError::error().with_message(err_text));
            JsPromise::reject(err, context)
        }
        Err(err_msg) => {
            let err = JsError::from_native(JsNativeError::error().with_message(err_msg));
            JsPromise::reject(err, context)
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
                        "properties": { "id": { "type": "string" } }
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
