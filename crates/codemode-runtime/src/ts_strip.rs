use oxc_allocator::Allocator;
use oxc_codegen::Codegen;
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_span::SourceType;
use oxc_transformer::{TransformOptions, Transformer};
use std::path::Path;
use thiserror::Error;

/// Default maximum UTF-8 source size accepted by the TypeScript stripper.
pub const DEFAULT_MAX_SOURCE_BYTES: usize = 256 * 1024;
/// Default maximum bracket, parenthesis, brace, or generic angle nesting depth.
pub const DEFAULT_MAX_NESTING_DEPTH: usize = 128;

/// Pre-parse guard limits applied before invoking the TypeScript parser.
#[derive(Debug, Clone, Copy)]
pub struct TranspileLimits {
    pub max_source_bytes: usize,
    pub max_nesting_depth: usize,
}

impl Default for TranspileLimits {
    fn default() -> Self {
        Self {
            max_source_bytes: DEFAULT_MAX_SOURCE_BYTES,
            max_nesting_depth: DEFAULT_MAX_NESTING_DEPTH,
        }
    }
}

/// Errors raised while parsing or stripping TypeScript syntax.
#[derive(Debug, Error)]
pub enum TranspileError {
    #[error("snippet size {actual_bytes} bytes exceeds limit of {limit_bytes} bytes")]
    SourceTooLarge {
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("snippet nesting depth exceeds limit of {limit_depth}")]
    NestingTooDeep { limit_depth: usize },
    #[error("TypeScript parse error: {0}")]
    Parse(String),
    #[error("TypeScript transform error: {0}")]
    Transform(String),
}

/// Strips TypeScript type annotations using default pre-parse limits.
pub fn transpile_snippet(source: &str) -> Result<String, TranspileError> {
    transpile_snippet_with_limits(source, TranspileLimits::default())
}

/// Strips TypeScript type annotations and emits executable JavaScript,
/// enforcing `limits` before invoking the recursive-descent parser.
///
/// The snippet is wrapped inside an `async function __codemode_main__()` so
/// top-level `await`, `return`, and TypeScript declarations (`interface`,
/// `type`, typed `const`/`let`, `as` assertions) all parse cleanly.
pub fn transpile_snippet_with_limits(
    source: &str,
    limits: TranspileLimits,
) -> Result<String, TranspileError> {
    if source.len() > limits.max_source_bytes {
        return Err(TranspileError::SourceTooLarge {
            actual_bytes: source.len(),
            limit_bytes: limits.max_source_bytes,
        });
    }
    check_nesting_depth(source, limits.max_nesting_depth)?;

    let wrapped =
        format!("async function __codemode_main__() {{\n{source}\n}}\n__codemode_main__();\n");
    let allocator = Allocator::default();
    let source_type = SourceType::ts();

    let parsed = Parser::new(&allocator, &wrapped, source_type).parse();
    if !parsed.diagnostics.is_empty() {
        let messages: Vec<String> = parsed.diagnostics.iter().map(ToString::to_string).collect();
        return Err(TranspileError::Parse(messages.join("; ")));
    }

    let mut program = parsed.program;
    let semantic = SemanticBuilder::new().build(&program);
    if !semantic.diagnostics.is_empty() {
        let messages: Vec<String> = semantic
            .diagnostics
            .iter()
            .map(ToString::to_string)
            .collect();
        return Err(TranspileError::Transform(messages.join("; ")));
    }

    let scoping = semantic.semantic.into_scoping();
    let mut transform_options = TransformOptions::default();
    transform_options.typescript.only_remove_type_imports = false;

    let result = Transformer::new(&allocator, Path::new("snippet.ts"), &transform_options)
        .build_with_scoping(scoping, &mut program);
    if !result.diagnostics.is_empty() {
        let messages: Vec<String> = result.diagnostics.iter().map(ToString::to_string).collect();
        return Err(TranspileError::Transform(messages.join("; ")));
    }

    Ok(Codegen::new().build(&program).code)
}

/// Scans `source` in O(N) time without recursion to reject pathological nesting
/// of `()`, `[]`, `{}`, or TypeScript generic `<>` before parsing.
fn check_nesting_depth(source: &str, max_depth: usize) -> Result<(), TranspileError> {
    let bytes = source.as_bytes();
    let mut i = 0;
    let mut delimiter_depth: usize = 0;
    let mut angle_depth: usize = 0;

    while i < bytes.len() {
        let b = bytes[i];

        // Skip line comments.
        if b == b'/' && bytes.get(i + 1) == Some(&b'/') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Skip block comments.
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // Skip quoted strings (`'`, `"`, `` ` ``).
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i = (i + 2).min(bytes.len());
                    continue;
                }
                if bytes[i] == quote {
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        match b {
            b'(' | b'[' | b'{' => {
                delimiter_depth += 1;
                if delimiter_depth > max_depth {
                    return Err(TranspileError::NestingTooDeep {
                        limit_depth: max_depth,
                    });
                }
                if b == b'{' {
                    angle_depth = 0;
                }
            }
            b')' | b']' | b'}' => {
                delimiter_depth = delimiter_depth.saturating_sub(1);
                if b == b'}' {
                    angle_depth = 0;
                }
            }
            b'<' => {
                angle_depth += 1;
                if angle_depth > max_depth {
                    return Err(TranspileError::NestingTooDeep {
                        limit_depth: max_depth,
                    });
                }
            }
            b'>' => {
                angle_depth = angle_depth.saturating_sub(1);
            }
            b';' => {
                angle_depth = 0;
            }
            _ => {}
        }
        i += 1;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_typescript_interfaces_and_annotations() {
        let ts = r#"
            interface Item { id: string; count: number; }
            const items: Item[] = [{ id: "a", count: 2 }, { id: "b", count: 5 }];
            const total: number = items.reduce((acc: number, i: Item) => acc + i.count, 0);
            return { total } as { total: number };
        "#;
        let js = transpile_snippet(ts).ok().unwrap_or_default();
        assert!(!js.contains("interface Item"));
        assert!(js.contains("__codemode_main__"));
        assert!(js.contains("return"));
    }

    #[test]
    fn rejects_deeply_nested_parentheses_and_generics_before_parsing() {
        let deep_parens = format!("return {}1{};", "(".repeat(200), ")".repeat(200));
        let err = transpile_snippet(&deep_parens).err();
        assert!(matches!(err, Some(TranspileError::NestingTooDeep { .. })));

        let deep_generics = format!(
            "type T = {}string{};",
            "Array<".repeat(200),
            ">".repeat(200)
        );
        let err = transpile_snippet(&deep_generics).err();
        assert!(matches!(err, Some(TranspileError::NestingTooDeep { .. })));
    }

    #[test]
    fn rejects_oversized_source_before_parsing() {
        let huge = "a".repeat(DEFAULT_MAX_SOURCE_BYTES + 1);
        let err = transpile_snippet(&huge).err();
        assert!(matches!(err, Some(TranspileError::SourceTooLarge { .. })));
    }
}
