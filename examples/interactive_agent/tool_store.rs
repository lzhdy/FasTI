use std::fs::{self, File};
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use super::growth::ToolDefinition;

pub trait ToolStore {
    fn load(&self) -> Result<Vec<ToolDefinition>, String>;
    fn save(&self, definition: &ToolDefinition) -> Result<(), String>;
    fn remove(&self, name: &str) -> Result<bool, String>;
}

pub struct JsonToolStore(pub PathBuf);

impl ToolStore for JsonToolStore {
    fn load(&self) -> Result<Vec<ToolDefinition>, String> {
        let file = match File::open(&self.0) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(format!("打开工具文件 {} 失败：{error}", self.0.display())),
        };
        serde_json::from_reader(file)
            .map_err(|error| format!("工具文件 {} 的 JSON 无效：{error}", self.0.display()))
    }

    fn save(&self, definition: &ToolDefinition) -> Result<(), String> {
        let mut definitions = self.load()?;
        if let Some(saved) = definitions
            .iter_mut()
            .find(|saved| saved.name == definition.name)
        {
            *saved = definition.clone();
        } else {
            definitions.push(definition.clone());
        }
        self.write_definitions(&definitions)
    }

    fn remove(&self, name: &str) -> Result<bool, String> {
        let mut definitions = self.load()?;
        let original_len = definitions.len();
        definitions.retain(|definition| definition.name != name);
        if definitions.len() == original_len {
            return Ok(false);
        }
        self.write_definitions(&definitions)?;
        Ok(true)
    }
}

impl JsonToolStore {
    fn write_definitions(&self, definitions: &[ToolDefinition]) -> Result<(), String> {
        let mut bytes = serde_json::to_vec_pretty(definitions)
            .map_err(|error| format!("序列化工具定义失败：{error}"))?;
        bytes.push(b'\n');
        self.replace_file(&bytes)
            .map_err(|error| format!("保存工具文件 {} 失败：{error}", self.0.display()))
    }

    fn replace_file(&self, bytes: &[u8]) -> io::Result<()> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut path = self.0.as_os_str().to_owned();
        path.push(format!(".{}.{}.tmp", std::process::id(), timestamp));
        let temporary = PathBuf::from(path);
        let mut file = File::create_new(&temporary)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        drop(file);
        let result = written.and_then(|()| fs::rename(&temporary, &self.0));
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
}
