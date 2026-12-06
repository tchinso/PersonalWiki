use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local, Utc};
use regex::Regex;
use serde_json::{Value, json};
use unicode_normalization::UnicodeNormalization;

use crate::{Document, References, casefold};

const TEMP_PREFIX: &str = ".personalwiki-write-";

#[derive(Clone)]
pub(crate) struct DataPaths {
    pub(crate) root: PathBuf,
    doc: PathBuf,
    json: PathBuf,
}

#[derive(Clone)]
pub(crate) struct FileState {
    pub(crate) mtime_ns: i64,
    pub(crate) size: i64,
}

impl DataPaths {
    pub(crate) fn new(root: impl AsRef<Path>) -> Result<Self> {
        let root = std::path::absolute(root)?;
        let doc = root.join("doc");
        let json = doc.join("json");
        Ok(Self { root, doc, json })
    }

    pub(crate) fn init(&self) -> Result<()> {
        for path in [
            &self.doc,
            &self.json,
            &self.root.join("img"),
            &self.root.join("file"),
        ] {
            fs::create_dir_all(path).with_context(|| format!("create {}", path.display()))?;
        }
        self.cleanup_stale_temps();
        let icon = self.root.join("img/icon.ico");
        if !icon.exists() {
            if let Err(error) = write_atomic(&icon, include_bytes!("../../../img/icon.ico")) {
                eprintln!("[WARN] failed to copy default favicon: {error:#}");
            }
        }
        Ok(())
    }

    pub(crate) fn databases(&self) -> [PathBuf; 3] {
        ["wiki.db", "wiki_fts.db", "wiki_token.db"].map(|name| self.root.join(name))
    }

    pub(crate) fn document(&self, slug: &str) -> Result<PathBuf> {
        ensure!(safe_component(slug), "invalid document slug");
        Ok(self.doc.join(format!("{slug}.md")))
    }

    pub(crate) fn sidecar(&self, slug: &str) -> Result<PathBuf> {
        ensure!(safe_component(slug), "invalid document slug");
        Ok(self.json.join(format!("{slug}.json")))
    }

    pub(crate) fn assets(&self, slug: &str) -> Result<[PathBuf; 2]> {
        Ok([self.document(slug)?, self.sidecar(slug)?])
    }

    pub(crate) fn document_journal(&self) -> PathBuf {
        self.root.join("wiki.document-recovery.json")
    }

    pub(crate) fn snapshot(&self) -> Result<BTreeMap<String, FileState>> {
        let mut files = BTreeMap::new();
        for entry in
            fs::read_dir(&self.doc).with_context(|| format!("read {}", self.doc.display()))?
        {
            let entry = entry?;
            let path = entry.path();
            let Some(slug) = path.file_stem().and_then(|name| name.to_str()) else {
                continue;
            };
            let extension = path
                .extension()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            let markdown =
                extension == "md" || cfg!(windows) && extension.eq_ignore_ascii_case("md");
            if markdown && safe_component(slug) && entry.file_type()?.is_file() {
                match file_state(&path) {
                    Ok(state) => {
                        files.insert(slug.to_owned(), state);
                    }
                    Err(error)
                        if error
                            .downcast_ref::<io::Error>()
                            .is_some_and(|e| e.kind() == io::ErrorKind::NotFound) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(files)
    }

    pub(crate) fn sidecar_mtime(&self) -> Result<i64> {
        Ok(mtime_ns(&fs::metadata(&self.json)?)?)
    }

    fn cleanup_stale_temps(&self) {
        for directory in [&self.doc, &self.json] {
            let Ok(entries) = fs::read_dir(directory) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if name
                    .strip_prefix(TEMP_PREFIX)
                    .and_then(|rest| rest.strip_suffix(".tmp"))
                    .is_some_and(|nonce| {
                        nonce.len() == 6 && nonce.bytes().all(|b| b.is_ascii_alphanumeric())
                    })
                    && entry.file_type().is_ok_and(|kind| kind.is_file())
                    && let Err(error) = fs::remove_file(entry.path())
                {
                    eprintln!(
                        "[WARN] failed to remove stale temp file {}: {error}",
                        entry.path().display()
                    );
                }
            }
        }
    }

    pub(crate) fn load_sidecar(&self, slug: &str) -> Value {
        self.sidecar(slug)
            .ok()
            .and_then(|path| read_text(&path).ok().flatten())
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}))
    }

    pub(crate) fn write_sidecar(&self, doc: &Document, references: &References) -> Result<()> {
        let mut tags = parse_tags(&doc.tags.join(","));
        tags.sort_by_cached_key(|tag| casefold(tag));
        let payload = json!({
            "title": doc.title,
            "slug": doc.slug,
            "created_at": doc.created_at,
            "updated_at": doc.updated_at,
            "tags": tags,
            "meta": doc.meta,
            "references": references,
        });
        write_text_atomic(
            &self.sidecar(&doc.slug)?,
            &serde_json::to_string_pretty(&payload)?,
        )
    }
}

pub(crate) fn safe_component(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', ':', '\0'])
}

pub(crate) fn acquire_data_lock(root: &Path) -> Result<File> {
    fs::create_dir_all(root)?;
    let path = root.join("wiki.lock");
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(path)?;
    if file.metadata()?.len() == 0 {
        file.write_all(&[0])?;
        file.flush()?;
    }
    // fs2 uses flock on Unix and LockFileEx on Windows. The latter overlaps
    // the first byte locked with msvcrt.locking by the Python backend.
    fs2::FileExt::try_lock_exclusive(&file).context(
        "PersonalWiki 데이터베이스가 이미 다른 프로세스에서 사용 중입니다. \
        실행 중인 PersonalWiki 또는 DBFix를 종료한 뒤 다시 시작해 주세요.",
    )?;
    Ok(file)
}

pub fn normalize_newlines(text: &str) -> String {
    text.replace("\r\r\n", "\n")
        .replace("\r\n", "\n")
        .replace('\r', "\n")
}

pub(crate) fn py_whitespace(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '\u{1c}'..='\u{1f}')
}

pub(crate) fn py_trim(text: &str) -> &str {
    text.trim_matches(py_whitespace)
}

pub fn slugify(title: &str) -> String {
    static ALNUM: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[\p{L}\p{N}]").unwrap());
    let mut slug = String::with_capacity(title.len());
    let mut buffer = [0; 4];
    let mut whitespace = false;
    for ch in title.nfkc() {
        if ch == '_' || py_whitespace(ch) {
            whitespace = true;
        } else if ch == '-'
            || ch.is_ascii_alphanumeric()
            || (!ch.is_ascii() && ALNUM.is_match(ch.encode_utf8(&mut buffer)))
        {
            if whitespace && !slug.is_empty() {
                slug.push('-');
            }
            whitespace = false;
            slug.push(ch);
        }
    }
    let slug = slug.trim_matches('-');
    if slug.is_empty() {
        "untitled".to_owned()
    } else {
        slug.to_lowercase()
    }
}

pub fn parse_tags(raw: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    raw.split(',')
        .map(py_trim)
        .filter(|tag| !tag.is_empty() && seen.insert(casefold(tag)))
        .map(str::to_owned)
        .collect()
}

pub(crate) fn sidecar_tags(value: &Value) -> Vec<String> {
    if let Some(tags) = value["tags"].as_array() {
        parse_tags(&tags.iter().map(python_str).collect::<Vec<_>>().join(","))
    } else {
        parse_tags(value["tags"].as_str().unwrap_or_default())
    }
}

fn python_str(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => "None".to_owned(),
        Value::Bool(value) => if *value { "True" } else { "False" }.to_owned(),
        _ => value.to_string(),
    }
}

fn normalize_reference(text: &str) -> String {
    py_trim(&text.nfkc().collect::<String>()).to_owned()
}

pub(crate) fn reference_key(text: &str) -> String {
    casefold(&normalize_reference(text))
}

fn unique_targets(values: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut seen = HashSet::new();
    values
        .into_iter()
        .map(|target| normalize_reference(&target))
        .filter(|target| !target.is_empty() && seen.insert(casefold(target)))
        .collect()
}

pub(crate) fn extract_references(text: &str) -> References {
    let (links, templates) = wiki_markdown::extract_references(text);
    References {
        links: unique_targets(links),
        templates: unique_targets(templates),
    }
}

pub(crate) fn sidecar_references(value: &Value) -> References {
    let list =
        |key: &str| unique_targets(value[key].as_array().into_iter().flatten().map(python_str));
    References {
        links: list("links"),
        templates: list("templates"),
    }
}

pub(crate) fn canonical_references(mut references: References) -> References {
    references.links.sort_by_cached_key(|item| casefold(item));
    references
        .templates
        .sort_by_cached_key(|item| casefold(item));
    references
}

pub(crate) fn read_text(path: &Path) -> Result<Option<String>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => ensure!(
            metadata.is_file(),
            "expected a regular file at {}",
            path.display()
        ),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("check {}", path.display())),
    }
    fs::read_to_string(path)
        .map(Some)
        .with_context(|| format!("read {}", path.display()))
}

pub(crate) fn read_text_normalized(path: &Path) -> Result<Option<String>> {
    Ok(read_text(path)?.map(|content| {
        if content.contains('\r') {
            normalize_newlines(&content)
        } else {
            content
        }
    }))
}

fn mtime_ns(metadata: &fs::Metadata) -> io::Result<i64> {
    let since_epoch = metadata.modified()?.duration_since(UNIX_EPOCH);
    let nanoseconds = match since_epoch {
        Ok(time) => time.as_nanos() as i128,
        Err(time) => -(time.duration().as_nanos() as i128),
    };
    i64::try_from(nanoseconds).map_err(io::Error::other)
}

pub(crate) fn file_state(path: &Path) -> Result<FileState> {
    let metadata =
        fs::symlink_metadata(path).with_context(|| format!("check {}", path.display()))?;
    ensure!(
        metadata.is_file(),
        "expected a regular file at {}",
        path.display()
    );
    Ok(FileState {
        mtime_ns: mtime_ns(&metadata)?,
        size: i64::try_from(metadata.len())?,
    })
}

pub(crate) fn modified_iso(nanos: i64) -> String {
    DateTime::<Utc>::from_timestamp_nanos(nanos)
        .with_timezone(&Local)
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string()
}

pub(crate) fn now_iso() -> String {
    Local::now().format("%Y-%m-%dT%H:%M:%S").to_string()
}

pub(crate) fn infer_title(content: &str, fallback: &str) -> String {
    static HEADING: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?m)^\s*#\s+(.+)$").unwrap());
    HEADING
        .captures(content)
        .and_then(|captures| captures.get(1))
        .map(|m| py_trim(m.as_str()))
        .filter(|title| !title.is_empty())
        .unwrap_or(fallback)
        .to_owned()
}

pub fn write_text_atomic(path: &Path, content: &str) -> Result<()> {
    write_atomic(path, content.as_bytes())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let Some(parent) = path.parent() else {
        bail!("file has no parent: {}", path.display());
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    fs::create_dir_all(parent)?;
    let mut file = tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .rand_bytes(6)
        .suffix(".tmp")
        .tempfile_in(parent)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist(path)
        .with_context(|| format!("replace {}", path.display()))?;
    sync_directory(parent)?;
    Ok(())
}

#[cfg(unix)]
pub(crate) fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(not(unix))]
pub(crate) fn sync_directory(_path: &Path) -> io::Result<()> {
    Ok(())
}

pub(crate) fn remove_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => sync_directory(path.parent().context("file has no parent")?)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error).with_context(|| format!("remove {}", path.display())),
    }
    Ok(())
}

pub(crate) fn rename_file(from: &Path, to: &Path) -> Result<()> {
    fs::rename(from, to).with_context(|| format!("move {} to {}", from.display(), to.display()))?;
    let from_parent = from.parent().context("source has no parent")?;
    let to_parent = to.parent().context("target has no parent")?;
    sync_directory(to_parent)?;
    if from_parent != to_parent {
        sync_directory(from_parent)?;
    }
    Ok(())
}
