use oxc_allocator::Allocator;
use oxc_codegen::Codegen;
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_span::SourceType;
use oxc_transformer::{TransformOptions, Transformer};
use std::path::Path;
use thiserror::Error;

/// Errors raised while parsing or stripping TypeScript syntax.
#[derive(Debug, Error)]
pub enum TranspileError {
    #[error("TypeScript parse error: {0}")]
    Parse(String),
    #[error("TypeScript transform error: {0}")]
    Transform(String),
}

/// Strips TypeScript type annotations and emits executable JavaScript.
///
/// The snippet is wrapped inside an `async function __codemode_main__()` so
/// top-level `await`, `return`, and TypeScript declarations (`interface`,
/// `type`, typed `const`/`let`, `as` assertions) all parse cleanly.
pub fn transpile_snippet(source: &str) -> Result<String, TranspileError> {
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
}
