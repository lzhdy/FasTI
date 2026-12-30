use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::util::{
    fnv1a64_file, kv_text, now_ms, read_kv, read_kv_opt, valid_component, write_atomic,
    write_kv_atomic,
};

#[derive(Debug, Clone)]
pub struct InstanceSpec {
    pub id: String,
    pub version: String,
    pub command: String,
    pub args: Vec<String>,
    pub restart_always: bool,
    pub max_restarts: u32,
    pub heartbeat_interval_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub start_timeout_ms: u64,
    pub stop_timeout_ms: u64,
    pub restart_backoff_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct HostConfig {
    pub handoff_command: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DesiredState {
    pub version: String,
    pub command: String,
    pub previous_version: Option<String>,
    pub previous_command: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Heartbeat {
    pub pid: u32,
    pub version: String,
    pub state: String,
    pub ts_ms: u64,
    pub seq: u64,
}

#[derive(Debug, Clone)]
pub struct ArtifactMeta {
    pub version: String,
    pub hash: String,
    pub size: u64,
    pub prepared_at_ms: u64,
    pub source: String,
    pub program: PathBuf,
}

pub fn config_dir(root: &Path) -> PathBuf {
    root.join("config")
}

pub fn desired_dir(root: &Path) -> PathBuf {
    root.join("state").join("desired")
}

pub fn run_dir(root: &Path, instance: &str) -> PathBuf {
    root.join("run").join("instances").join(instance)
}

pub fn heartbeat_path(root: &Path, instance: &str) -> PathBuf {
    run_dir(root, instance).join("heartbeat.conf")
}

pub fn stop_marker_path(root: &Path, instance: &str) -> PathBuf {
    run_dir(root, instance).join("stop")
}

pub fn instance_version_dir(root: &Path, instance: &str, version: &str) -> PathBuf {
    root.join("versions").join(instance).join(version)
}

pub fn host_version_dir(root: &Path, version: &str) -> PathBuf {
    root.join("host-versions").join(version)
}

pub fn plan_dir(root: &Path) -> PathBuf {
    root.join("handoff")
}

pub fn control_dir(root: &Path) -> PathBuf {
    root.join("control")
}

pub fn status_path(root: &Path) -> PathBuf {
    root.join("host").join("status.conf")
}

pub fn host_lock_path(root: &Path) -> PathBuf {
    root.join("host.lock")
}

pub fn logs_dir(root: &Path) -> PathBuf {
    root.join("logs")
}

pub fn ensure_dirs(root: &Path) -> Result<(), String> {
    for dir in [
        config_dir(root),
        desired_dir(root),
        run_dir(root, "_"),
        root.join("versions"),
        root.join("host-versions"),
        plan_dir(root),
        control_dir(root),
        root.join("host"),
        logs_dir(root),
    ] {
        fs::create_dir_all(&dir).map_err(|e| format!("create {} failed: {e}", dir.display()))?;
    }
    // Remove the placeholder created for run/instances; keep instances dir itself.
    let placeholder = run_dir(root, "_");
    let _ = fs::remove_dir(&placeholder);
    fs::create_dir_all(root.join("run").join("instances"))
        .map_err(|e| format!("create run/instances failed: {e}"))?;
    Ok(())
}

fn parse_u64(
    map: &BTreeMap<String, String>,
    key: &str,
    default: u64,
) -> Result<u64, String> {
    match map.get(key) {
        None => Ok(default),
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| format!("{key} must be an integer, got {raw:?}")),
    }
}

pub fn load_instances(root: &Path) -> Result<Vec<InstanceSpec>, String> {
    let path = config_dir(root).join("instances.conf");
    let text =
        fs::read_to_string(&path).map_err(|e| format!("read {} failed: {e}", path.display()))?;

    let mut sections: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut current: Option<String> = None;
    for (line_no, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let id = line[1..line.len() - 1].trim().to_string();
            if !valid_component(&id) {
                return Err(format!("invalid instance id {id:?} at line {}", line_no + 1));
            }
            if sections.contains_key(&id) {
                return Err(format!("duplicate instance section {id}"));
            }
            sections.insert(id.clone(), BTreeMap::new());
            current = Some(id);
        } else if let Some((key, value)) = line.split_once('=') {
            let Some(id) = &current else {
                return Err(format!("key outside section at line {}", line_no + 1));
            };
            sections
                .get_mut(id)
                .expect("current section exists")
                .insert(key.trim().to_string(), value.trim().to_string());
        } else {
            return Err(format!("invalid manifest line {}: {raw:?}", line_no + 1));
        }
    }

    let mut specs = Vec::new();
    for (id, map) in sections {
        let version = map
            .get("version")
            .cloned()
            .ok_or_else(|| format!("instance {id} missing version"))?;
        if !valid_component(&version) {
            return Err(format!("invalid version {version:?} for instance {id}"));
        }
        let command = map
            .get("command")
            .cloned()
            .ok_or_else(|| format!("instance {id} missing command"))?;
        let mut args_indexed: BTreeMap<usize, String> = BTreeMap::new();
        for (key, value) in &map {
            if let Some(index) = key.strip_prefix("arg.") {
                let index: usize = index
                    .parse()
                    .map_err(|_| format!("invalid arg index {key:?} for instance {id}"))?;
                args_indexed.insert(index, value.clone());
            }
        }
        let args = args_indexed.into_values().collect();
        let restart = map
            .get("restart")
            .map(String::as_str)
            .unwrap_or("always");
        let restart_always = match restart {
            "always" | "on-failure" => true,
            "never" => false,
            other => return Err(format!("instance {id} has invalid restart={other:?}")),
        };
        let spec = InstanceSpec {
            id,
            version,
            command,
            args,
            restart_always,
            max_restarts: parse_u64(&map, "max_restarts", 3)? as u32,
            heartbeat_interval_ms: parse_u64(&map, "heartbeat_interval_ms", 100)?,
            heartbeat_timeout_ms: parse_u64(&map, "heartbeat_timeout_ms", 2000)?,
            start_timeout_ms: parse_u64(&map, "start_timeout_ms", 3000)?,
            stop_timeout_ms: parse_u64(&map, "stop_timeout_ms", 2000)?,
            restart_backoff_ms: parse_u64(&map, "restart_backoff_ms", 200)?,
        };
        specs.push(spec);
    }
    if specs.is_empty() {
        return Err(format!("{} contains no instance sections", path.display()));
    }
    Ok(specs)
}

pub fn load_host_config(root: &Path) -> HostConfig {
    let path = config_dir(root).join("host.conf");
    let map = read_kv_opt(&path).unwrap_or_default();
    HostConfig {
        handoff_command: map
            .get("handoff_command")
            .filter(|value| !value.is_empty())
            .cloned(),
    }
}

pub fn desired_path(root: &Path, instance: &str) -> PathBuf {
    desired_dir(root).join(format!("{instance}.conf"))
}

pub fn load_or_init_desired(root: &Path, spec: &InstanceSpec) -> Result<DesiredState, String> {
    let path = desired_path(root, &spec.id);
    if let Some(map) = read_kv_opt(&path) {
        let version = map
            .get("version")
            .cloned()
            .ok_or_else(|| format!("desired state for {} missing version", spec.id))?;
        let command = map
            .get("command")
            .cloned()
            .ok_or_else(|| format!("desired state for {} missing command", spec.id))?;
        return Ok(DesiredState {
            version,
            command,
            previous_version: map.get("previous_version").cloned(),
            previous_command: map.get("previous_command").cloned(),
        });
    }
    let desired = DesiredState {
        version: spec.version.clone(),
        command: spec.command.clone(),
        previous_version: None,
        previous_command: None,
    };
    save_desired(root, &spec.id, &desired)?;
    Ok(desired)
}

pub fn save_desired(root: &Path, instance: &str, desired: &DesiredState) -> Result<(), String> {
    let mut map = BTreeMap::new();
    map.insert("version".to_string(), desired.version.clone());
    map.insert("command".to_string(), desired.command.clone());
    if let Some(previous_version) = &desired.previous_version {
        map.insert("previous_version".to_string(), previous_version.clone());
    }
    if let Some(previous_command) = &desired.previous_command {
        map.insert("previous_command".to_string(), previous_command.clone());
    }
    map.insert("updated_at_ms".to_string(), now_ms().to_string());
    write_kv_atomic(&desired_path(root, instance), &map)
}

pub fn read_heartbeat(root: &Path, instance: &str) -> Option<Heartbeat> {
    let map = read_kv_opt(&heartbeat_path(root, instance))?;
    let pid = map.get("pid")?.parse().ok()?;
    let version = map.get("version")?.clone();
    let state = map.get("state")?.clone();
    let ts_ms = map.get("ts_ms")?.parse().ok()?;
    let seq = map.get("seq").and_then(|v| v.parse().ok()).unwrap_or(0);
    Some(Heartbeat {
        pid,
        version,
        state,
        ts_ms,
        seq,
    })
}

pub fn write_heartbeat(
    root: &Path,
    instance: &str,
    pid: u32,
    version: &str,
    state: &str,
    seq: u64,
) -> Result<(), String> {
    let mut map = BTreeMap::new();
    map.insert("pid".to_string(), pid.to_string());
    map.insert("version".to_string(), version.to_string());
    map.insert("state".to_string(), state.to_string());
    map.insert("ts_ms".to_string(), now_ms().to_string());
    map.insert("seq".to_string(), seq.to_string());
    write_kv_atomic(&heartbeat_path(root, instance), &map)
}

pub fn program_file_name() -> String {
    format!("program{}", std::env::consts::EXE_SUFFIX)
}

pub fn prepare_artifact(
    root: &Path,
    instance: Option<&str>,
    version: &str,
    source: &Path,
) -> Result<ArtifactMeta, String> {
    if !valid_component(version) {
        return Err(format!("invalid version {version:?}"));
    }
    if let Some(instance) = instance {
        if !valid_component(instance) {
            return Err(format!("invalid instance id {instance:?}"));
        }
    }
    if !source.is_file() {
        return Err(format!("artifact source {} is not a file", source.display()));
    }
    let dir = match instance {
        Some(instance) => instance_version_dir(root, instance, version),
        None => host_version_dir(root, version),
    };
    fs::create_dir_all(&dir).map_err(|e| format!("create {} failed: {e}", dir.display()))?;
    let program = dir.join(program_file_name());
    let manifest_path = dir.join("manifest.conf");
    let (source_hash, source_size) =
        fnv1a64_file(source).map_err(|e| format!("hash {} failed: {e}", source.display()))?;

    if program.exists() {
        let (existing_hash, existing_size) =
            fnv1a64_file(&program).map_err(|e| format!("hash {} failed: {e}", program.display()))?;
        if existing_hash == source_hash && existing_size == source_size {
            if let Ok(meta) = load_artifact_verified(&dir) {
                return Ok(meta);
            }
            return Err(format!(
                "prepared artifact {} has invalid metadata",
                program.display()
            ));
        }
        return Err(format!(
            "version {version} is already prepared with different content"
        ));
    }

    let tmp = dir.join(format!(".program.{}.{}.tmp", std::process::id(), now_ms()));
    fs::copy(source, &tmp).map_err(|e| format!("copy {} failed: {e}", source.display()))?;
    let (tmp_hash, tmp_size) =
        fnv1a64_file(&tmp).map_err(|e| format!("hash {} failed: {e}", tmp.display()))?;
    if tmp_hash != source_hash || tmp_size != source_size {
        let _ = fs::remove_file(&tmp);
        return Err("artifact changed while being prepared".to_string());
    }
    fs::rename(&tmp, &program).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!("rename {} failed: {e}", program.display())
    })?;

    let prepared_at_ms = now_ms();
    let hash = format!("{source_hash:016x}");
    let mut map = BTreeMap::new();
    map.insert("version".to_string(), version.to_string());
    map.insert("hash".to_string(), hash.clone());
    map.insert("hash_algorithm".to_string(), "fnv1a64".to_string());
    map.insert("size".to_string(), source_size.to_string());
    map.insert("prepared_at_ms".to_string(), prepared_at_ms.to_string());
    map.insert("source".to_string(), source.display().to_string());
    write_kv_atomic(&manifest_path, &map)?;
    Ok(ArtifactMeta {
        version: version.to_string(),
        hash,
        size: source_size,
        prepared_at_ms,
        source: source.display().to_string(),
        program,
    })
}

pub fn load_artifact_verified(dir: &Path) -> Result<ArtifactMeta, String> {
    let manifest_path = dir.join("manifest.conf");
    let map = read_kv(&manifest_path)?;
    let version = map
        .get("version")
        .cloned()
        .ok_or_else(|| format!("{} missing version", manifest_path.display()))?;
    let expected_hash = map
        .get("hash")
        .cloned()
        .ok_or_else(|| format!("{} missing hash", manifest_path.display()))?;
    let expected_size: u64 = map
        .get("size")
        .ok_or_else(|| format!("{} missing size", manifest_path.display()))?
        .parse()
        .map_err(|_| format!("{} has invalid size", manifest_path.display()))?;
    let program = dir.join(program_file_name());
    if !program.is_file() {
        return Err(format!("missing program artifact {}", program.display()));
    }
    let (hash, size) =
        fnv1a64_file(&program).map_err(|e| format!("hash {} failed: {e}", program.display()))?;
    if format!("{hash:016x}") != expected_hash || size != expected_size {
        return Err(format!(
            "artifact integrity check failed for {} (expected {} {}, got {:016x} {})",
            program.display(),
            expected_hash,
            expected_size,
            hash,
            size
        ));
    }
    Ok(ArtifactMeta {
        version,
        hash: expected_hash,
        size,
        prepared_at_ms: map
            .get("prepared_at_ms")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        source: map.get("source").cloned().unwrap_or_default(),
        program,
    })
}

pub fn load_instance_artifact(
    root: &Path,
    instance: &str,
    version: &str,
) -> Result<ArtifactMeta, String> {
    load_artifact_verified(&instance_version_dir(root, instance, version))
}

pub fn load_host_artifact(root: &Path, version: &str) -> Result<ArtifactMeta, String> {
    load_artifact_verified(&host_version_dir(root, version))
}

pub fn write_text_atomic(path: &Path, text: &str) -> Result<(), String> {
    write_atomic(path, text)
}

pub fn kv_file_text(map: &BTreeMap<String, String>) -> String {
    kv_text(map)
}
