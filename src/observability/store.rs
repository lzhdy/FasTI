//! 可替换的事实存储契约与首版 JSONL 实现。

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use super::facts::{Fact, FactPage, FactQuery, InvalidRecord};

pub type StoreResult<T> = Result<T, String>;

/// 存储只负责持久化与读取；编号、来源顺序、脱敏和缺口由观察器分配。
pub trait FactStore: Send {
    fn latest_id(&self) -> StoreResult<u64>;
    /// 原子追加一批记录。返回错误时不得假设整批都未写入。
    fn append(&mut self, facts: &[Fact]) -> StoreResult<()>;
    fn query(&self, query: &FactQuery) -> StoreResult<FactPage>;
    /// 按时间清理正常记录；存在坏行时应拒绝，避免销毁损坏证据。
    fn prune(&mut self, before_ms: u64, keep_errors_and_gaps: bool) -> StoreResult<usize>;
}

/// 无外部中间件的内存实现，主要用于测试和临时嵌入。
#[derive(Default)]
pub struct MemoryFactStore {
    facts: Vec<Fact>,
}

impl MemoryFactStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl FactStore for MemoryFactStore {
    fn latest_id(&self) -> StoreResult<u64> {
        Ok(self.facts.iter().map(|fact| fact.id).max().unwrap_or(0))
    }

    fn append(&mut self, facts: &[Fact]) -> StoreResult<()> {
        self.facts.extend(facts.iter().cloned());
        Ok(())
    }

    fn query(&self, query: &FactQuery) -> StoreResult<FactPage> {
        Ok(page_from_iter(
            self.facts.iter().cloned(),
            query,
            Vec::new(),
        ))
    }

    fn prune(&mut self, before_ms: u64, keep_errors_and_gaps: bool) -> StoreResult<usize> {
        let before = self.facts.len();
        self.facts.retain(|fact| {
            fact.ts_ms >= before_ms || (keep_errors_and_gaps && retain_error_or_gap(fact))
        });
        Ok(before - self.facts.len())
    }
}

fn page_from_iter(
    facts: impl Iterator<Item = Fact>,
    query: &FactQuery,
    invalid_records: Vec<InvalidRecord>,
) -> FactPage {
    let limit = query.limit.clamp(1, 1000);
    let mut page = FactPage {
        next_after_id: query.after_id,
        ..FactPage::default()
    };
    for fact in facts {
        if !query.matches(&fact) {
            continue;
        }
        if page.facts.len() == limit {
            page.has_more = true;
            break;
        }
        page.next_after_id = fact.id;
        page.facts.push(fact);
    }
    page.invalid_records = invalid_records;
    page
}

fn retain_error_or_gap(fact: &Fact) -> bool {
    fact.error.is_some()
        || fact.status == "error"
        || fact.kind == "observation.gap"
        || fact.kind == "observation.delivery_unknown"
}

/// 一文件一日志，每行一个 JSON 对象。单进程内多线程共享一个写锁；
/// 目录锁阻止两个观察器同时追加同一文件。查询按记录 id 稳定排序。
pub struct JsonlFactStore {
    path: PathBuf,
    file: File,
    _lock: File,
    sync_each: bool,
    needs_newline: bool,
}

impl JsonlFactStore {
    pub fn open(path: impl AsRef<Path>, sync_each: bool) -> StoreResult<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("创建观察目录失败：{error}"))?;
        }
        let lock_path = path.with_extension("jsonl.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|error| format!("打开观察锁失败：{error}"))?;
        // 进程退出或上一句柄刚关闭时，锁释放可能与重开短暂交错；只做有限等待，
        // 真正的存活写入者仍会在超时后被拒绝，不会变成多写入者。
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
        loop {
            match fs2::FileExt::try_lock_exclusive(&lock) {
                Ok(()) => break,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(error) => {
                    return Err(format!(
                        "观察日志已被其他写入者占用（{}）：{error}",
                        lock_path.display()
                    ));
                }
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)
            .map_err(|error| format!("打开观察 JSONL 失败：{error}"))?;
        let needs_newline = file_needs_newline(&path)?;
        Ok(Self {
            path,
            file,
            _lock: lock,
            sync_each,
            needs_newline,
        })
    }

    fn read_bytes(&self) -> StoreResult<Vec<u8>> {
        let mut bytes = Vec::new();
        File::open(&self.path)
            .map_err(|error| format!("重新打开观察日志失败：{error}"))?
            .read_to_end(&mut bytes)
            .map_err(|error| format!("读取观察日志失败：{error}"))?;
        Ok(bytes)
    }

    fn high_water_path(&self) -> PathBuf {
        self.path.with_extension("highwater")
    }

    fn read_high_water(&self) -> StoreResult<u64> {
        let path = self.high_water_path();
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(format!("读取观察编号高水位失败：{error}")),
        };
        let text =
            std::str::from_utf8(&bytes).map_err(|_| "观察编号高水位不是 UTF-8 数字".to_string())?;
        text.trim()
            .parse::<u64>()
            .map_err(|error| format!("观察编号高水位无效：{error}"))
    }

    fn persist_high_water(&self, id: u64) -> StoreResult<()> {
        if id <= self.read_high_water()? {
            return Ok(());
        }
        let path = self.high_water_path();
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let temporary = parent.join(format!(
            ".facts-highwater-{}-{}.tmp",
            std::process::id(),
            super::now_nanos()
        ));
        let result = (|| -> StoreResult<()> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)
                .map_err(|error| format!("创建观察编号高水位临时文件失败：{error}"))?;
            file.write_all(id.to_string().as_bytes())
                .map_err(|error| format!("写入观察编号高水位失败：{error}"))?;
            file.sync_all()
                .map_err(|error| format!("同步观察编号高水位失败：{error}"))?;
            std::fs::rename(&temporary, &path)
                .map_err(|error| format!("替换观察编号高水位失败：{error}"))?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = std::fs::remove_file(&temporary);
            return Err(error);
        }
        Ok(())
    }

    fn decode(bytes: &[u8]) -> (Vec<Fact>, Vec<InvalidRecord>, bool) {
        if bytes.is_empty() {
            return (Vec::new(), Vec::new(), false);
        }
        let ends_newline = bytes.ends_with(b"\n");
        let mut facts = Vec::new();
        let mut invalid = Vec::new();
        let parts: Vec<&[u8]> = bytes.split(|byte| *byte == b'\n').collect();
        let last_index = parts.len().saturating_sub(1);
        for (index, line) in parts.into_iter().enumerate() {
            if line.is_empty() {
                continue;
            }
            let line_no = (index + 1) as u64;
            let incomplete_tail = index == last_index && !ends_newline;
            match serde_json::from_slice::<Fact>(line) {
                Ok(fact) => facts.push(fact),
                Err(error) => invalid.push(InvalidRecord {
                    line: line_no,
                    reason: format!("JSON 解析失败：{error}"),
                    incomplete_tail,
                }),
            }
            if incomplete_tail {
                invalid.push(InvalidRecord {
                    line: line_no,
                    reason: "记录缺少换行边界；已保留原字节，首次追加前会补换行".into(),
                    incomplete_tail: true,
                });
            }
        }
        facts.sort_by_key(|fact| fact.id);
        (facts, invalid, !ends_newline)
    }

    fn reopen_append(&mut self) -> StoreResult<()> {
        self.file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.path)
            .map_err(|error| format!("重开观察 JSONL 失败：{error}"))?;
        self.needs_newline = file_needs_newline(&self.path)?;
        Ok(())
    }
}

fn file_needs_newline(path: &Path) -> StoreResult<bool> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("检查观察日志边界失败：{error}")),
    };
    let metadata = file
        .metadata()
        .map_err(|error| format!("读取观察日志元数据失败：{error}"))?;
    if metadata.len() == 0 {
        return Ok(false);
    }
    let mut last = [0u8; 1];
    std::io::Seek::seek(&mut file, std::io::SeekFrom::End(-1))
        .map_err(|error| format!("定位观察日志尾部失败：{error}"))?;
    file.read_exact(&mut last)
        .map_err(|error| format!("读取观察日志尾字节失败：{error}"))?;
    Ok(last[0] != b'\n')
}

impl FactStore for JsonlFactStore {
    fn latest_id(&self) -> StoreResult<u64> {
        let (facts, _, _) = Self::decode(&self.read_bytes()?);
        let max_fact = facts.iter().map(|fact| fact.id).max().unwrap_or(0);
        // 清理会移走最大编号；独立高水位保证重启后也不会重用旧游标。
        Ok(max_fact.max(self.read_high_water()?))
    }

    fn append(&mut self, facts: &[Fact]) -> StoreResult<()> {
        if facts.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::new();
        if self.needs_newline {
            bytes.push(b'\n');
            self.needs_newline = false;
        }
        for fact in facts {
            serde_json::to_writer(&mut bytes, fact)
                .map_err(|error| format!("序列化观察事实失败：{error}"))?;
            bytes.push(b'\n');
        }
        if let Err(error) = self.file.write_all(&bytes) {
            // 部分写入可能留下未闭合尾行；重开并探测边界，避免下一条事实粘在半行后面。
            let _ = self.reopen_append();
            return Err(format!("追加观察日志失败：{error}"));
        }
        if self.sync_each {
            if let Err(error) = self.file.sync_all() {
                let _ = self.reopen_append();
                return Err(format!("同步观察日志失败：{error}"));
            }
        }
        Ok(())
    }

    fn query(&self, query: &FactQuery) -> StoreResult<FactPage> {
        let (facts, invalid, _) = Self::decode(&self.read_bytes()?);
        Ok(page_from_iter(facts.into_iter(), query, invalid))
    }

    fn prune(&mut self, before_ms: u64, keep_errors_and_gaps: bool) -> StoreResult<usize> {
        let bytes = self.read_bytes()?;
        let (facts, invalid, _) = Self::decode(&bytes);
        if !invalid.is_empty() {
            return Err("观察日志存在坏行或未闭合尾部，拒绝自动清理；请先人工核查".into());
        }
        let retained: Vec<Fact> = facts
            .iter()
            .filter(|fact| {
                fact.ts_ms >= before_ms || (keep_errors_and_gaps && retain_error_or_gap(fact))
            })
            .cloned()
            .collect();
        let removed = facts.len().saturating_sub(retained.len());
        let highest_id = facts.iter().map(|fact| fact.id).max().unwrap_or(0);
        // 必须先持久化高水位再替换日志：即使在两步之间崩溃，也不会退回旧编号。
        self.persist_high_water(highest_id)?;
        let parent = self
            .path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        let unique = format!(".facts-{}-{}.tmp", std::process::id(), super::now_nanos());
        let temporary = parent.join(unique);
        let result = (|| -> StoreResult<()> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)
                .map_err(|error| format!("创建观察清理临时文件失败：{error}"))?;
            for fact in &retained {
                serde_json::to_writer(&mut file, fact)
                    .map_err(|error| format!("序列化待保留事实失败：{error}"))?;
                file.write_all(b"\n")
                    .map_err(|error| format!("写入观察清理临时文件失败：{error}"))?;
            }
            file.sync_all()
                .map_err(|error| format!("同步观察清理临时文件失败：{error}"))?;
            std::fs::rename(&temporary, &self.path)
                .map_err(|error| format!("替换观察日志失败：{error}"))?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = std::fs::remove_file(&temporary);
            return Err(error);
        }
        self.reopen_append()?;
        Ok(removed)
    }
}
