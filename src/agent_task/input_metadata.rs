//! HTTP 和 agent-drain 共用的输入协议。保留旧提交的标签拼写，便于重放和幂等匹配。

use crate::contracts::{Audience, InputSource};

const SOURCES: &[(&str, &str)] = &[
    ("user_text", "UserText"),
    ("voice", "Voice"),
    ("scheduled", "Scheduled"),
    ("proactive", "Proactive"),
    ("system", "System"),
];

pub(crate) fn parse_source(value: &str) -> Result<InputSource, String> {
    SOURCES
        .iter()
        .find(|(wire, _)| *wire == value)
        .map(|(_, label)| (*label).into())
        .ok_or_else(|| format!("未知 source：{value}"))
}

pub(crate) fn parse_audience_flag(value: &str) -> Result<Audience, String> {
    match value {
        "default" => Ok("Default".into()),
        "all" => Ok("All".into()),
        other => Err(format!("未知 audience：{other}")),
    }
}

pub(crate) fn persona(value: &str) -> Result<Audience, String> {
    if value.trim().is_empty() {
        return Err("audience.persona 不能为空".to_string());
    }
    if value.contains('\0') {
        return Err("audience.persona 不能包含 NUL".to_string());
    }
    Ok(Audience::Attributes(
        [("Persona".into(), value.into())].into(),
    ))
}

#[cfg(feature = "host")]
pub(crate) fn source_name(source: Option<&str>) -> &str {
    let label = source.unwrap_or("UserText");
    SOURCES
        .iter()
        .find(|(_, stored)| *stored == label)
        .map_or(label, |(wire, _)| *wire)
}

#[cfg(feature = "host")]
pub(crate) fn audience_json(audience: Option<&Audience>) -> serde_json::Value {
    use serde_json::json;
    match audience {
        None => json!("default"),
        Some(Audience::Label(label)) if label == "Default" => json!("default"),
        Some(Audience::Label(label)) if label == "All" => json!("all"),
        Some(Audience::Attributes(fields)) if fields.len() == 1 => match fields.get("Persona") {
            Some(id) => json!({ "persona": id }),
            None => json!(fields),
        },
        Some(other) => json!(other),
    }
}

#[cfg(all(test, feature = "host"))]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn host_metadata_preserves_legacy_labels_and_defaults() {
        assert_eq!(source_name(None), "user_text");
        assert_eq!(audience_json(None), json!("default"));
        for (wire, stored) in [
            ("user_text", "UserText"),
            ("voice", "Voice"),
            ("scheduled", "Scheduled"),
            ("proactive", "Proactive"),
            ("system", "System"),
        ] {
            assert_eq!(parse_source(wire).unwrap(), stored);
            assert_eq!(source_name(Some(stored)), wire);
        }
        for (wire, stored) in [("default", "Default"), ("all", "All")] {
            let target = parse_audience_flag(wire).unwrap();
            assert_eq!(json!(target), stored);
            assert_eq!(audience_json(Some(&target)), wire);
        }
        let target = persona("p").unwrap();
        assert_eq!(json!(target), json!({"Persona": "p"}));
        assert_eq!(audience_json(Some(&target)), json!({"persona": "p"}));
    }
}
