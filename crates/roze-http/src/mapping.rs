//! Request wire options are applied before serde inserts default values.
use roze_error::RozeError;
use serde_json::Value;

fn invalid(field: &str) -> RozeError {
    RozeError::BadRequest(format!("invalid value or dependency for field {field}"))
}

/// Range syntax follows [min:max], with open endpoints written as parentheses.
/// Keep integer comparisons exact even beyond the f64 mantissa.
pub fn in_range(value: &str, range: &str) -> bool {
    if !range.starts_with(['[', '(']) || !range.ends_with([']', ')']) {
        return false;
    }
    let Some((min, max)) = range[1..range.len() - 1].split_once(':') else {
        return false;
    };
    let Ok(number) = value.parse::<f64>() else {
        return false;
    };
    if !number.is_finite() {
        return false;
    }
    let compare = |other: &str| {
        if let (Ok(a), Ok(b)) = (value.parse::<i128>(), other.parse::<i128>()) {
            return Some(a.cmp(&b));
        }
        number.partial_cmp(&other.parse::<f64>().ok().filter(|v| v.is_finite())?)
    };
    (min.is_empty()
        || compare(min).is_some_and(|o| o.is_gt() || (o.is_eq() && range.starts_with('['))))
        && (max.is_empty()
            || compare(max).is_some_and(|o| o.is_lt() || (o.is_eq() && range.ends_with(']'))))
}

/// Each rule targets a containing object, then a field within it.
/// Apply parent rules first so child values can inherit their defaults.
pub fn apply(root: &mut Value, rules: &[(&[&str], &str, &str)]) -> Result<(), RozeError> {
    'rules: for &(path, key, options) in rules {
        let mut current = &mut *root;
        let mut parent = None;
        for segment in path {
            if options.split(',').any(|s| s == "inherit") {
                parent = current.get(key).cloned();
            }
            let Some(child) = current.get_mut(*segment) else {
                continue 'rules;
            };
            current = child;
        }
        let Some(obj) = current.as_object_mut() else {
            return Err(invalid(key));
        };
        let has = |name: &str| options.split(',').any(|s| s == name);
        for dep in options
            .split(',')
            .filter_map(|s| s.strip_prefix("optional="))
        {
            let (dep, invert) = dep.strip_prefix('!').map_or((dep, false), |s| (s, true));
            if (obj.contains_key(dep) == obj.contains_key(key)) == invert {
                return Err(invalid(key));
            }
        }
        let Some(value) = obj.get_mut(key) else {
            continue;
        };
        if has("inherit") {
            if let (Some(Value::Object(defaults)), Some(fields)) = (parent, value.as_object_mut()) {
                for (k, v) in defaults {
                    fields.entry(k).or_insert(v);
                }
            }
        }
        if has("string") {
            let raw = value.as_str().ok_or_else(|| invalid(key))?;
            let parsed: Value = serde_json::from_str(raw).map_err(|_| invalid(key))?;
            if !(parsed.is_number() || parsed.is_boolean()) {
                return Err(invalid(key));
            }
            *value = parsed;
        }
        if let Some(range) = options.split(',').find_map(|s| s.strip_prefix("range=")) {
            if !value.is_number() || !in_range(&value.to_string(), range) {
                return Err(invalid(key));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn preserves_range_and_dependencies() {
        let rules: &[(&[&str], &str, &str)] = &[(&[], "x", "optional=dep,range=[1:10]")];
        for mut input in [json!({}), json!({"dep":false,"x":1})] {
            apply(&mut input, rules).unwrap();
        }
        for mut input in [
            json!({"dep":true}),
            json!({"x":5}),
            json!({"dep":true,"x":11}),
        ] {
            assert!(apply(&mut input, rules).is_err());
        }
        for v in ["NaN", "inf", "-inf", "1"] {
            assert!(!in_range(v, "[0:1)"));
        }
        assert!(!in_range("9007199254740993", "[0:9007199254740992]"));
    }
    #[test]
    fn inherits_then_overrides() {
        let mut input = json!({"endpoint":{"port":8080,"host":"localhost"},"service":{"dep":"yes","endpoint":{"port":8888}}});
        apply(
            &mut input,
            &[(&["service"], "endpoint", "optional=dep,inherit")],
        )
        .unwrap();
        assert_eq!(
            input["service"]["endpoint"],
            json!({"port":8888,"host":"localhost"})
        );
    }
}
