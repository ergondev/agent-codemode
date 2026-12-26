use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

/// Errors raised while constructing or validating an MCP tool catalog.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchemaError {
    #[error("server name must not be empty")]
    EmptyServerName,
    #[error("tool name must not be empty in server '{server}'")]
    EmptyToolName { server: String },
    #[error("duplicate server name '{server}'")]
    DuplicateServer { server: String },
    #[error("duplicate tool name '{tool}' in server '{server}'")]
    DuplicateTool { server: String, tool: String },
    #[error(
        "identifier collision: servers '{first}' and '{second}' both map to TypeScript identifier '{ident}'"
    )]
    ServerIdentifierCollision {
        first: String,
        second: String,
        ident: String,
    },
    #[error(
        "identifier collision in server '{server}': tools '{first}' and '{second}' both map to TypeScript identifier '{ident}'"
    )]
    ToolIdentifierCollision {
        server: String,
        first: String,
        second: String,
        ident: String,
    },
}

/// Complete catalog of introspected MCP servers and their tools.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Catalog {
    #[serde(default)]
    pub servers: Vec<ServerSpec>,
}

/// Metadata and tool list for one MCP server.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ServerSpec {
    /// Logical MCP server name (for example, `momento`, `t3-code`, `ais-mcp`).
    pub name: String,
    /// Optional human-readable description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Tools exposed by this server.
    #[serde(default)]
    pub tools: Vec<ToolSpec>,
}

/// Specification of a single MCP tool, matching the MCP `tools/list` wire shape.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolSpec {
    /// Raw MCP tool name (for example, `get_issue` or `t3_thread_read`).
    pub name: String,
    /// Optional human-readable description rendered as JSDoc.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema describing the tool's input object.
    #[serde(
        rename = "inputSchema",
        alias = "input_schema",
        default = "default_input_schema"
    )]
    pub input_schema: Value,
    /// Optional JSON Schema describing the tool's structured output.
    #[serde(
        rename = "outputSchema",
        alias = "output_schema",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub output_schema: Option<Value>,
}

fn default_input_schema() -> Value {
    serde_json::json!({
        "type": "object",
        "properties": {},
        "additionalProperties": false
    })
}

/// Request sent from the sandboxed runtime to a host `ToolDispatcher`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCallRequest {
    pub server: String,
    pub tool: String,
    pub arguments: Value,
}

/// Result returned by a host `ToolDispatcher` to the sandboxed runtime.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCallResponse {
    pub content: Value,
    #[serde(default)]
    pub is_error: bool,
}

impl Catalog {
    /// Creates a new catalog from a list of servers.
    #[must_use]
    pub fn new(servers: Vec<ServerSpec>) -> Self {
        Self { servers }
    }

    /// Validates that server and tool names are non-empty, unique, and map to
    /// collision-free TypeScript identifiers.
    pub fn validate(&self) -> Result<(), SchemaError> {
        let mut seen_servers = BTreeSet::new();
        let mut server_idents: BTreeMap<String, String> = BTreeMap::new();

        for server in &self.servers {
            if server.name.trim().is_empty() {
                return Err(SchemaError::EmptyServerName);
            }
            if !seen_servers.insert(server.name.as_str()) {
                return Err(SchemaError::DuplicateServer {
                    server: server.name.clone(),
                });
            }
            let s_ident = to_ts_identifier(&server.name);
            if let Some(prev) = server_idents.insert(s_ident.clone(), server.name.clone()) {
                return Err(SchemaError::ServerIdentifierCollision {
                    first: prev,
                    second: server.name.clone(),
                    ident: s_ident,
                });
            }

            let mut seen_tools = BTreeSet::new();
            let mut tool_idents: BTreeMap<String, String> = BTreeMap::new();
            for tool in &server.tools {
                if tool.name.trim().is_empty() {
                    return Err(SchemaError::EmptyToolName {
                        server: server.name.clone(),
                    });
                }
                if !seen_tools.insert(tool.name.as_str()) {
                    return Err(SchemaError::DuplicateTool {
                        server: server.name.clone(),
                        tool: tool.name.clone(),
                    });
                }
                let t_ident = to_ts_identifier(&tool.name);
                if let Some(prev) = tool_idents.insert(t_ident.clone(), tool.name.clone()) {
                    return Err(SchemaError::ToolIdentifierCollision {
                        server: server.name.clone(),
                        first: prev,
                        second: tool.name.clone(),
                        ident: t_ident,
                    });
                }
            }
        }
        Ok(())
    }

    /// Looks up a server by its raw MCP name.
    #[must_use]
    pub fn find_server(&self, name: &str) -> Option<&ServerSpec> {
        self.servers.iter().find(|s| s.name == name)
    }

    /// Looks up a tool by raw MCP server and tool name.
    #[must_use]
    pub fn find_tool(&self, server: &str, tool: &str) -> Option<&ToolSpec> {
        self.find_server(server)
            .and_then(|s| s.tools.iter().find(|t| t.name == tool))
    }

    /// Returns a filtered copy of the catalog containing only the requested servers.
    #[must_use]
    pub fn filter_servers(&self, names: &[String]) -> Self {
        if names.is_empty() {
            return self.clone();
        }
        let wanted: BTreeSet<&str> = names.iter().map(String::as_str).collect();
        Self {
            servers: self
                .servers
                .iter()
                .filter(|s| wanted.contains(s.name.as_str()))
                .cloned()
                .collect(),
        }
    }
}

/// Converts an arbitrary MCP server or tool name (for example `t3-code` or
/// `cloudwarden-secrets__secret_get`) into a valid camelCase TypeScript
/// identifier.
#[must_use]
pub fn to_ts_identifier(raw: &str) -> String {
    let parts = split_words(raw);
    if parts.is_empty() {
        return "_tool".to_owned();
    }
    let mut out = String::new();
    for (idx, part) in parts.iter().enumerate() {
        let lower = part.to_ascii_lowercase();
        if idx == 0 {
            out.push_str(&lower);
        } else {
            let mut chars = lower.chars();
            if let Some(first) = chars.next() {
                out.push(first.to_ascii_uppercase());
                out.extend(chars);
            }
        }
    }
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    if is_ts_reserved(&out) {
        out.push('_');
    }
    out
}

/// Converts an arbitrary MCP name into a PascalCase TypeScript type name.
#[must_use]
pub fn to_pascal_case(raw: &str) -> String {
    let parts = split_words(raw);
    if parts.is_empty() {
        return "Tool".to_owned();
    }
    let mut out = String::new();
    for part in parts {
        let lower = part.to_ascii_lowercase();
        let mut chars = lower.chars();
        if let Some(first) = chars.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(chars);
        }
    }
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out.insert(0, 'T');
    }
    out
}

fn split_words(raw: &str) -> Vec<&str> {
    raw.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect()
}

fn is_ts_reserved(ident: &str) -> bool {
    matches!(
        ident,
        "break"
            | "case"
            | "catch"
            | "class"
            | "const"
            | "continue"
            | "debugger"
            | "default"
            | "delete"
            | "do"
            | "else"
            | "enum"
            | "export"
            | "extends"
            | "false"
            | "finally"
            | "for"
            | "function"
            | "if"
            | "import"
            | "in"
            | "instanceof"
            | "new"
            | "null"
            | "return"
            | "super"
            | "switch"
            | "this"
            | "throw"
            | "true"
            | "try"
            | "typeof"
            | "var"
            | "void"
            | "while"
            | "with"
            | "yield"
            | "let"
            | "static"
            | "implements"
            | "interface"
            | "package"
            | "private"
            | "protected"
            | "public"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_normalisation_handles_hyphens_and_reserved_words() {
        assert_eq!(to_ts_identifier("t3-code"), "t3Code");
        assert_eq!(to_ts_identifier("get_issue"), "getIssue");
        assert_eq!(to_ts_identifier("delete"), "delete_");
        assert_eq!(to_ts_identifier("123-run"), "_123Run");
        assert_eq!(to_pascal_case("t3-code"), "T3Code");
        assert_eq!(to_pascal_case("get_issue"), "GetIssue");
    }

    #[test]
    fn catalog_validation_rejects_collisions() {
        let cat = Catalog::new(vec![
            ServerSpec {
                name: "t3-code".into(),
                description: None,
                tools: vec![],
            },
            ServerSpec {
                name: "t3_code".into(),
                description: None,
                tools: vec![],
            },
        ]);
        let err = cat.validate().err();
        assert!(matches!(
            err,
            Some(SchemaError::ServerIdentifierCollision { .. })
        ));
    }
}
