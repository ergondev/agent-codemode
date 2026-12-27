use crate::RuntimeError;
use boa_engine::property::PropertyKey;
use boa_engine::{Context, JsObject, JsString, JsValue};
use serde_json::{Map, Number, Value};
use std::collections::BTreeSet;

const MAX_JSON_DEPTH: usize = 64;
const MAX_JSON_NODES: usize = 50_000;

struct ConvertBudget {
    max_bytes: usize,
    used_bytes: usize,
    nodes: usize,
    active_objects: BTreeSet<usize>,
}

impl ConvertBudget {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            nodes: 0,
            active_objects: BTreeSet::new(),
        }
    }

    fn charge_node(&mut self, approx_bytes: usize) -> Result<(), RuntimeError> {
        self.nodes += 1;
        if self.nodes > MAX_JSON_NODES {
            return Err(RuntimeError::OutputTooLarge {
                actual_bytes: self.used_bytes,
                limit_bytes: self.max_bytes,
            });
        }
        self.used_bytes = self.used_bytes.saturating_add(approx_bytes);
        if self.used_bytes > self.max_bytes {
            return Err(RuntimeError::OutputTooLarge {
                actual_bytes: self.used_bytes,
                limit_bytes: self.max_bytes,
            });
        }
        Ok(())
    }
}

/// Converts a Boa `JsValue` into a `serde_json::Value` safely without calling
/// Boa's `JsValue::to_json` (which can panic on `undefined` or overflow the
/// stack on cyclic/deeply-nested graphs).
///
/// Enforces maximum depth, cycle detection, node count, and byte budget during
/// traversal before allocating large collections.
pub fn js_value_to_json(
    val: &JsValue,
    context: &mut Context,
    max_bytes: usize,
) -> Result<Value, RuntimeError> {
    let mut budget = ConvertBudget::new(max_bytes);
    match convert_value(val, context, &mut budget, 0)? {
        Some(v) => Ok(v),
        None => Ok(Value::Null),
    }
}

/// Formats a `JsValue` into a bounded string for `console.*` output.
pub fn js_value_to_console_string(
    val: &JsValue,
    context: &mut Context,
    max_bytes: usize,
) -> String {
    if val.is_undefined() {
        return "undefined".to_owned();
    }
    if val.is_null() {
        return "null".to_owned();
    }
    if let Some(s) = val.as_string() {
        return truncate_utf8(&s.to_std_string_escaped(), max_bytes);
    }
    match js_value_to_json(val, context, max_bytes) {
        Ok(Value::String(s)) => truncate_utf8(&s, max_bytes),
        Ok(other) => truncate_utf8(&other.to_string(), max_bytes),
        Err(_) => match val.to_string(context) {
            Ok(s) => truncate_utf8(&s.to_std_string_escaped(), max_bytes),
            Err(_) => "[unserialisable]".to_owned(),
        },
    }
}

pub fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_owned()
}

fn convert_value(
    val: &JsValue,
    context: &mut Context,
    budget: &mut ConvertBudget,
    depth: usize,
) -> Result<Option<Value>, RuntimeError> {
    if depth > MAX_JSON_DEPTH {
        return Err(RuntimeError::Serialisation(format!(
            "maximum JSON nesting depth of {MAX_JSON_DEPTH} exceeded"
        )));
    }

    if val.is_undefined() || val.is_symbol() {
        return Ok(None);
    }
    if val.is_null() {
        budget.charge_node(4)?;
        return Ok(Some(Value::Null));
    }
    if let Some(b) = val.as_boolean() {
        budget.charge_node(if b { 4 } else { 5 })?;
        return Ok(Some(Value::Bool(b)));
    }
    if let Some(i) = val.as_i32() {
        budget.charge_node(12)?;
        return Ok(Some(Value::Number(Number::from(i))));
    }
    if let Some(f) = val.as_number() {
        budget.charge_node(24)?;
        return match Number::from_f64(f) {
            Some(num) => Ok(Some(Value::Number(num))),
            None => Ok(Some(Value::Null)),
        };
    }
    if let Some(s) = val.as_string() {
        let utf8 = s.to_std_string_escaped();
        budget.charge_node(utf8.len().saturating_add(2))?;
        return Ok(Some(Value::String(utf8)));
    }
    if val.is_bigint() {
        return Err(RuntimeError::Serialisation(
            "BigInt values cannot be serialised to JSON".to_owned(),
        ));
    }
    if let Some(obj) = val.as_object() {
        return convert_object(&obj, context, budget, depth);
    }

    Ok(None)
}

fn convert_object(
    obj: &JsObject,
    context: &mut Context,
    budget: &mut ConvertBudget,
    depth: usize,
) -> Result<Option<Value>, RuntimeError> {
    if obj.is_callable() {
        return Ok(None);
    }

    let obj_id = std::ptr::from_ref(obj.as_ref()) as usize;
    if !budget.active_objects.insert(obj_id) {
        return Err(RuntimeError::Serialisation(
            "cannot serialise cyclic object structure to JSON".to_owned(),
        ));
    }

    let result = if obj.is_array() {
        convert_array(obj, context, budget, depth)
    } else {
        convert_plain_object(obj, context, budget, depth)
    };

    budget.active_objects.remove(&obj_id);
    result
}

fn convert_array(
    obj: &JsObject,
    context: &mut Context,
    budget: &mut ConvertBudget,
    depth: usize,
) -> Result<Option<Value>, RuntimeError> {
    let len_val = obj
        .get(JsString::from("length"), context)
        .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
    let len_u64 = len_val
        .to_length(context)
        .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;

    // Reject sparse or huge arrays before allocating anything.
    let remaining_nodes = MAX_JSON_NODES.saturating_sub(budget.nodes);
    let remaining_bytes = budget.max_bytes.saturating_sub(budget.used_bytes);
    let len = usize::try_from(len_u64).unwrap_or(usize::MAX);
    if len > remaining_nodes || len.saturating_mul(2) > remaining_bytes {
        return Err(RuntimeError::OutputTooLarge {
            actual_bytes: len.saturating_mul(2),
            limit_bytes: budget.max_bytes,
        });
    }

    budget.charge_node(2)?;
    let mut out = Vec::with_capacity(len);
    for idx in 0..len {
        let elem = obj
            .get(idx, context)
            .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
        let converted = convert_value(&elem, context, budget, depth + 1)?.unwrap_or(Value::Null);
        out.push(converted);
    }
    Ok(Some(Value::Array(out)))
}

fn convert_plain_object(
    obj: &JsObject,
    context: &mut Context,
    budget: &mut ConvertBudget,
    depth: usize,
) -> Result<Option<Value>, RuntimeError> {
    budget.charge_node(2)?;
    let keys = obj
        .own_property_keys(context)
        .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;

    let mut map = Map::new();
    for key in keys {
        let key_str = match &key {
            PropertyKey::String(s) => s.to_std_string_escaped(),
            PropertyKey::Index(idx) => idx.get().to_string(),
            PropertyKey::Symbol(_) => continue,
        };
        let is_enum = boa_engine::builtins::object::OrdinaryObject::property_is_enumerable(
            &JsValue::from(obj.clone()),
            &[JsValue::from(JsString::from(key_str.as_str()))],
            context,
        )
        .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
        if !is_enum.to_boolean() {
            continue;
        }
        let prop_val = obj
            .get(key, context)
            .map_err(|e| RuntimeError::Serialisation(e.to_string()))?;
        if let Some(converted) = convert_value(&prop_val, context, budget, depth + 1)? {
            budget.charge_node(key_str.len().saturating_add(4))?;
            map.insert(key_str, converted);
        }
    }
    Ok(Some(Value::Object(map)))
}
