use clap::{Parser, Subcommand};
use codemode_mcp::upstream::{UpstreamConfig, UpstreamMcpDispatcher};
use codemode_mcp::{FixtureDispatcher, McpServer};
use codemode_runtime::subprocess::{SubprocessExecutor, run_worker_stdio};
use codemode_runtime::{ExecutionLimits, ToolDispatcher};
use codemode_schema::Catalog;
use codemode_tsgen::{TsGenOptions, generate_declarations};
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::{self, BufReader};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

#[derive(Debug, Parser)]
#[command(
    name = "agent-codemode",
    version,
    about = "Rust Code Mode runtime and typed TypeScript MCP binding generator"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Introspect one or more live stdio MCP servers and emit a catalog JSON file.
    Introspect {
        /// Path to a JSON upstream MCP server config file (`{"mcpServers": {...}}`).
        #[arg(long)]
        config: PathBuf,
        /// Optional output path (prints to stdout when omitted).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Filter to specific MCP server names.
        #[arg(long = "server")]
        servers: Vec<String>,
    },
    /// Generate TypeScript (.d.ts) bindings from a catalog JSON or live upstream MCP config.
    GenTypes {
        /// Path to a static JSON MCP catalog file.
        #[arg(long, conflicts_with = "config")]
        catalog: Option<PathBuf>,
        /// Path to a live upstream MCP server config file (`{"mcpServers": {...}}`).
        #[arg(long, conflicts_with = "catalog")]
        config: Option<PathBuf>,
        /// Optional output path (prints to stdout when omitted).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Filter to specific MCP server names.
        #[arg(long = "server")]
        servers: Vec<String>,
    },
    /// Execute a TypeScript or JavaScript snippet inside an isolated sandbox worker.
    Run {
        /// Path to a static JSON MCP catalog file.
        #[arg(long, conflicts_with = "config")]
        catalog: Option<PathBuf>,
        /// Path to a live upstream MCP server config file (`{"mcpServers": {...}}`).
        #[arg(long, conflicts_with = "catalog")]
        config: Option<PathBuf>,
        /// Optional JSON map of fixture tool responses ("server.tool": <json>) for `--catalog`.
        #[arg(long, conflicts_with = "config")]
        fixtures: Option<PathBuf>,
        /// Inline TypeScript or JavaScript snippet.
        #[arg(long, conflicts_with = "file")]
        code: Option<String>,
        /// Path to a TypeScript or JavaScript snippet file.
        #[arg(long, conflicts_with = "code")]
        file: Option<PathBuf>,
        /// Maximum host tool calls permitted during execution.
        #[arg(long, default_value_t = 64)]
        max_calls: usize,
        /// Maximum wall-clock execution time in milliseconds.
        #[arg(long, default_value_t = 15_000)]
        timeout_ms: u64,
        /// Virtual memory limit (MiB) for the sandbox worker (`0` disables RLIMIT_AS).
        #[arg(long, default_value_t = 512)]
        max_memory_mib: u64,
    },
    /// Run the stdio MCP JSON-RPC 2.0 server.
    Serve {
        /// Path to a static JSON MCP catalog file.
        #[arg(long, conflicts_with = "config")]
        catalog: Option<PathBuf>,
        /// Path to a live upstream MCP server config file (`{"mcpServers": {...}}`).
        #[arg(long, conflicts_with = "catalog")]
        config: Option<PathBuf>,
        /// Optional JSON map of fixture tool responses ("server.tool": <json>) for `--catalog`.
        #[arg(long, conflicts_with = "config")]
        fixtures: Option<PathBuf>,
        /// Maximum host tool calls per execution.
        #[arg(long, default_value_t = 64)]
        max_calls: usize,
        /// Maximum wall-clock execution time in milliseconds.
        #[arg(long, default_value_t = 15_000)]
        timeout_ms: u64,
        /// Virtual memory limit (MiB) per sandbox worker (`0` disables RLIMIT_AS).
        #[arg(long, default_value_t = 512)]
        max_memory_mib: u64,
    },
    /// Internal isolated sandbox worker invoked by `run` and `serve`.
    #[command(name = "__worker", hide = true)]
    Worker,
}

fn load_catalog(path: &PathBuf) -> Result<Catalog, String> {
    let raw =
        fs::read_to_string(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    serde_json::from_str(&raw).map_err(|e| format!("invalid catalog JSON {}: {e}", path.display()))
}

fn load_fixtures(path: Option<&PathBuf>) -> Result<FixtureDispatcher, String> {
    let Some(path) = path else {
        return Ok(FixtureDispatcher::default());
    };
    let raw =
        fs::read_to_string(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let map: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(&raw).map_err(|e| format!("invalid fixtures JSON: {e}"))?;
    let mut parsed = BTreeMap::new();
    for (k, v) in map {
        let Some((server, tool)) = k.split_once('.') else {
            return Err(format!("fixture key '{k}' must use 'server.tool' format"));
        };
        parsed.insert((server.to_owned(), tool.to_owned()), v);
    }
    Ok(FixtureDispatcher::new(parsed))
}

fn load_catalog_and_dispatcher(
    catalog_path: Option<&PathBuf>,
    config_path: Option<&PathBuf>,
    fixtures_path: Option<&PathBuf>,
) -> Result<(Catalog, Arc<dyn ToolDispatcher>), String> {
    match (catalog_path, config_path) {
        (Some(cat_path), None) => {
            let cat = load_catalog(cat_path)?;
            let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(load_fixtures(fixtures_path)?);
            Ok((cat, dispatcher))
        }
        (None, Some(cfg_path)) => {
            let cfg = UpstreamConfig::from_file(cfg_path).map_err(|e| e.to_string())?;
            let (dispatcher, cat) =
                UpstreamMcpDispatcher::connect_all(&cfg).map_err(|e| e.to_string())?;
            Ok((cat, Arc::new(dispatcher)))
        }
        _ => Err("provide either --catalog or --config".to_owned()),
    }
}

fn current_executor() -> Result<SubprocessExecutor, String> {
    let exe = env::current_exe()
        .map_err(|e| format!("failed to resolve current executable for sandbox worker: {e}"))?;
    Ok(SubprocessExecutor::new(exe))
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<(), String> {
    match cli.command {
        Command::Worker => run_worker_stdio(),
        Command::Introspect {
            config,
            out,
            servers,
        } => {
            let cfg = UpstreamConfig::from_file(&config)
                .map_err(|e| e.to_string())?
                .filter_servers(&servers);
            let (_dispatcher, cat) =
                UpstreamMcpDispatcher::connect_all(&cfg).map_err(|e| e.to_string())?;
            let encoded = serde_json::to_string_pretty(&cat).map_err(|e| e.to_string())?;
            if let Some(out_path) = out {
                fs::write(&out_path, format!("{encoded}\n"))
                    .map_err(|e| format!("failed to write {}: {e}", out_path.display()))?;
            } else {
                println!("{encoded}");
            }
            Ok(())
        }
        Command::GenTypes {
            catalog,
            config,
            out,
            servers,
        } => {
            let cat = match (catalog, config) {
                (Some(cat_path), None) => load_catalog(&cat_path)?.filter_servers(&servers),
                (None, Some(cfg_path)) => {
                    let cfg = UpstreamConfig::from_file(&cfg_path)
                        .map_err(|e| e.to_string())?
                        .filter_servers(&servers);
                    let (_dispatcher, cat) =
                        UpstreamMcpDispatcher::connect_all(&cfg).map_err(|e| e.to_string())?;
                    cat
                }
                _ => return Err("provide either --catalog or --config".to_owned()),
            };
            let dts =
                generate_declarations(&cat, &TsGenOptions::default()).map_err(|e| e.to_string())?;
            if let Some(out_path) = out {
                fs::write(&out_path, dts)
                    .map_err(|e| format!("failed to write {}: {e}", out_path.display()))?;
            } else {
                print!("{dts}");
            }
            Ok(())
        }
        Command::Run {
            catalog,
            config,
            fixtures,
            code,
            file,
            max_calls,
            timeout_ms,
            max_memory_mib,
        } => {
            let (cat, dispatcher) =
                load_catalog_and_dispatcher(catalog.as_ref(), config.as_ref(), fixtures.as_ref())?;
            let snippet = match (code, file) {
                (Some(c), None) => c,
                (None, Some(f)) => fs::read_to_string(&f)
                    .map_err(|e| format!("failed to read {}: {e}", f.display()))?,
                _ => return Err("provide either --code or --file".to_owned()),
            };
            let limits = ExecutionLimits {
                max_tool_calls: max_calls,
                max_wall_time_ms: timeout_ms,
                max_memory_bytes: max_memory_mib.saturating_mul(1024 * 1024),
                ..ExecutionLimits::default()
            };
            let executor = current_executor()?;
            let output = executor
                .execute(&cat, &dispatcher, &limits, &snippet)
                .map_err(|e| e.to_string())?;
            let json_out = serde_json::to_string_pretty(&output).map_err(|e| e.to_string())?;
            println!("{json_out}");
            Ok(())
        }
        Command::Serve {
            catalog,
            config,
            fixtures,
            max_calls,
            timeout_ms,
            max_memory_mib,
        } => {
            let (cat, dispatcher) =
                load_catalog_and_dispatcher(catalog.as_ref(), config.as_ref(), fixtures.as_ref())?;
            let limits = ExecutionLimits {
                max_tool_calls: max_calls,
                max_wall_time_ms: timeout_ms,
                max_memory_bytes: max_memory_mib.saturating_mul(1024 * 1024),
                ..ExecutionLimits::default()
            };
            let executor = current_executor()?;
            let server = McpServer::new(cat, dispatcher, limits).with_subprocess_executor(executor);
            let stdin = io::stdin();
            let stdout = io::stdout();
            server
                .serve_stdio(BufReader::new(stdin.lock()), stdout.lock())
                .map_err(|e| e.to_string())
        }
    }
}
