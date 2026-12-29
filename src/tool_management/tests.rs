use std::sync::Arc;

use crate::tool_management::{Executors, Growth, ToolDefinition, ToolSource};
use crate::{CancelToken, Registry, Tool, ToolCtx, ToolOutput};
use serde_json::json;

struct Reader;

impl Tool for Reader {
    fn name(&self) -> &str {
        "read_file"
    }

    fn run(&self, _: &str, _: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("7"))
    }
}

fn call(registry: &Registry, name: &str, args: &str) -> Result<ToolOutput, String> {
    let ctx = ToolCtx::new("test".into(), CancelToken::default(), Arc::new(|_| {}));
    registry.get(name).unwrap().run(args, &ctx)
}

fn definition(name: &str, factor: u32) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: format!("multiply by {factor}"),
        input_schema: json!({"type":"object","required":["n"]}),
        executor: "quickjs".into(),
        implementation: json!({"source":format!("({{n}}) => n * {factor}")}),
    }
}

#[test]
fn registration_reserves_a_name_without_granting_access() {
    let growth = Growth::new(Executors::default());
    let catalog = growth.catalog();
    catalog.register_host(Arc::new(Reader)).unwrap();
    let info = catalog.get("read_file").unwrap();
    assert_eq!(info.source, ToolSource::Host);
    assert!(!info.active);
    assert!(
        info.version.is_none() && info.definition.is_none() && info.pinned_definition.is_none()
    );
    assert_eq!(
        catalog.get("create_tool").unwrap().source,
        ToolSource::Management
    );
    assert_eq!(catalog.entries().len(), 3);
    let before = growth.registry();
    assert!(!before.has("read_file"));
    let collision = definition("read_file", 2);
    for name in ["create_tool", "update_tool"] {
        let args = serde_json::to_string(&collision).unwrap();
        assert!(call(&before, name, &args)
            .err()
            .unwrap()
            .contains("由宿主提供"));
    }
    assert!(catalog
        .create(collision.clone())
        .unwrap_err()
        .contains("由宿主提供"));
    assert!(catalog
        .update(collision)
        .unwrap_err()
        .contains("由宿主提供"));
    assert!(!catalog.unload("read_file"));
    catalog.set_active("read_file", true).unwrap();
    catalog.set_active("create_tool", false).unwrap();
    assert_eq!(growth.registry().names(), ["read_file", "update_tool"]);
    assert_eq!(before.names(), ["create_tool", "update_tool"]);
}

#[cfg(feature = "quickjs")]
#[test]
fn failed_store_operations_leave_the_catalog_unchanged() {
    struct ReadOnly(Vec<ToolDefinition>);
    impl super::ToolStore for ReadOnly {
        fn load(&self) -> Result<Vec<ToolDefinition>, String> {
            Ok(self.0.clone())
        }

        fn save(&self, _: &ToolDefinition) -> Result<(), String> {
            Err("read only".into())
        }

        fn remove(&self, _: &str) -> Result<bool, String> {
            Err("read only".into())
        }
    }

    let mut executors = Executors::default();
    executors.register("quickjs", super::QuickJs);
    let mut growth = Growth::new(executors);
    let catalog = growth.catalog();
    let saved = definition("scale", 2);
    let invalid = ReadOnly(vec![saved.clone(), definition("create_tool", 3)]);
    assert!(growth.restore(Box::new(invalid)).is_err());
    assert!(!catalog.has_store());
    assert!(catalog.get("scale").is_none());

    growth
        .restore(Box::new(ReadOnly(vec![saved.clone()])))
        .unwrap();
    catalog.update(definition("scale", 3)).unwrap();
    assert!(catalog.pin("scale").is_err());
    assert!(catalog.unpin("scale").is_err());
    let info = catalog.get("scale").unwrap();
    assert_eq!(info.definition, Some(definition("scale", 3)));
    assert_eq!(info.pinned_definition, Some(saved));
}

#[cfg(feature = "codemode")]
#[test]
fn codemode_and_registry_share_the_same_authorization_and_revision_snapshot() {
    let mut executors = Executors::default();
    executors.register("quickjs", super::QuickJs);
    let mut growth = Growth::new(executors);
    growth.enable_codemode(Default::default()).unwrap();
    let catalog = growth.catalog();
    assert_eq!(
        catalog.get("codemode").unwrap().source,
        ToolSource::CodeMode
    );
    catalog.register_host(Arc::new(Reader)).unwrap();
    catalog.create(definition("scale", 2)).unwrap();
    let script =
        json!({"script":"return callTool('scale', {n:Number(callTool('read_file', {}))});"})
            .to_string();
    let compose = |registry: &Registry| {
        let output = call(registry, "codemode", &script).unwrap();
        serde_json::from_str::<serde_json::Value>(&output.content).unwrap()
    };
    assert_eq!(compose(&growth.registry())["calls"][0]["status"], "denied");
    catalog.set_active("read_file", true).unwrap();
    let first = growth.registry();
    catalog.update(definition("scale", 3)).unwrap();
    let second = growth.registry();
    let info = catalog.get("scale").unwrap();
    assert_eq!(info.source, ToolSource::Dynamic);
    assert_eq!(info.version, Some(2));
    assert_eq!(info.definition, Some(definition("scale", 3)));
    catalog.set_active("read_file", false).unwrap();
    assert!(!growth.registry().has("read_file"));
    assert_eq!(compose(&growth.registry())["calls"][0]["status"], "denied");
    for (registry, expected) in [(&first, 14), (&second, 21)] {
        assert_eq!(compose(registry)["result"], expected);
        assert_eq!(
            call(registry, "scale", r#"{"n":7}"#).unwrap().content,
            expected.to_string()
        );
    }
    catalog.set_active("read_file", true).unwrap();
    assert!(catalog.unload("scale"));
    assert_eq!(compose(&growth.registry())["calls"][1]["status"], "denied");
}
