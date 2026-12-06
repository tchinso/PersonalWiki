use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use chrono::Local;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::files::{
    DataPaths, FileState, acquire_data_lock, read_text, remove_file, rename_file, safe_component,
    sync_directory,
};
use crate::sync::ImportMode;
use crate::{
    Document, WikiDb, checkpoint, corpus_revision, document_row, query_all, set_meta,
    write_text_atomic,
};

const OLD_MOVING: &str = "moving_old";
const NEW_INSTALLING: &str = "installing_new";

#[derive(Clone, Debug)]
pub struct RebuildStats {
    pub imported: usize,
    pub skipped: usize,
    pub token_terms: usize,
    pub backup_dir: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct SwapManifest {
    version: u32,
    backup_dir: String,
    phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_files: Option<BTreeSet<String>>,
}

#[derive(Default)]
struct Previous {
    docs: BTreeMap<String, Document>,
    doc_sequence: i64,
    revision: i64,
}

pub fn rebuild_databases(data_dir: impl AsRef<Path>) -> Result<RebuildStats> {
    let paths = DataPaths::new(data_dir)?;
    let _lock = acquire_data_lock(&paths.root)?;
    paths.init()?;
    recover_database_swap(&paths)?;
    if paths.document_journal().try_exists()? {
        let mut db = WikiDb::open(paths.clone())?;
        db.recover_document_mutation()?;
    }
    rebuild_locked(&paths, false)
}

pub(crate) fn rebuild_locked(paths: &DataPaths, automatic: bool) -> Result<RebuildStats> {
    let markdown = paths.snapshot()?;
    let previous = match read_previous(&paths.databases()[0]) {
        Ok(previous) => previous,
        Err(error) if crate::is_recoverable_startup_error(&error) => {
            ensure!(
                !markdown.is_empty(),
                "cannot recover unreadable main database from an empty document directory: {error:#}"
            );
            eprintln!(
                "[WARN] previous database metadata is unreadable; recovering from sidecars: {error:#}"
            );
            Previous::default()
        }
        Err(error) => return Err(error.context("cannot read previous database metadata safely")),
    };
    let temp = [
        "wiki.rebuild.db",
        "wiki_fts.rebuild.db",
        "wiki_token.rebuild.db",
    ]
    .map(|name| paths.root.join(name));
    for path in &temp {
        remove_family(path)?;
    }
    let (imported, skipped, token_terms) =
        match rebuild_into(paths, &temp, &markdown, &previous, automatic) {
            Ok(result) => result,
            Err(error) => {
                for path in &temp {
                    if let Err(cleanup) = remove_family(path) {
                        eprintln!(
                            "[WARN] failed to remove temporary database {}: {cleanup:#}",
                            path.display()
                        );
                    }
                }
                return Err(error);
            }
        };
    let backup_dir = replace_databases(paths, &temp)?;
    let installed = WikiDb::open(paths.clone())?;
    let main = installed.main.unchecked_transaction()?;
    installed.repair_sidecars()?;
    installed.mark_sidecar_current()?;
    main.commit()?;
    Ok(RebuildStats {
        imported,
        skipped,
        token_terms,
        backup_dir,
    })
}

fn read_previous(path: &Path) -> Result<Previous> {
    if !path.try_exists()? {
        return Ok(Previous::default());
    }
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let exists = |name: &str| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = ?)",
            [name],
            |row| row.get::<_, bool>(0),
        )
    };
    if !exists("docs")? {
        return Ok(Previous::default());
    }
    let columns = query_all(&conn, "PRAGMA table_info(docs)", [], |row| {
        row.get::<_, String>(1)
    })?;
    let column = |name: &'static str, default: &'static str| {
        if columns.iter().any(|field| field == name) {
            name
        } else {
            default
        }
    };
    let file_time = column("content_mtime_ns", "0");
    let file_size = column("content_size", "-1");
    let documents = query_all(
        &conn,
        &format!(
            "SELECT id, title, slug, file_path, meta_json, created_at, updated_at, {file_time}, {file_size} FROM docs"
        ),
        [],
        document_row,
    )?;
    let mut id_by_slug = BTreeMap::new();
    let mut docs = BTreeMap::new();
    for doc in documents {
        id_by_slug.insert(doc.id, doc.slug.clone());
        docs.insert(doc.slug.clone(), doc);
    }
    if exists("doc_tags")? && exists("tags")? {
        let mut statement = conn.prepare(
            "SELECT dt.doc_id, t.name FROM doc_tags dt JOIN tags t ON t.id = dt.tag_id
             ORDER BY dt.doc_id, t.name COLLATE NOCASE",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            if let Some(slug) = id_by_slug.get(&row.get::<_, i64>(0)?)
                && let Some(doc) = docs.get_mut(slug)
            {
                doc.tags.push(row.get(1)?);
            }
        }
    }
    if exists("doc_references")? {
        let mut statement = conn.prepare(
            "SELECT source_doc_id, ref_type, raw_target FROM doc_references ORDER BY source_doc_id, ref_type, raw_target COLLATE NOCASE"
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            if let Some(slug) = id_by_slug.get(&row.get::<_, i64>(0)?)
                && let Some(doc) = docs.get_mut(slug)
            {
                let targets = if row.get_ref(1)?.as_str()? == "template" {
                    &mut doc.references.templates
                } else {
                    &mut doc.references.links
                };
                targets.push(row.get(2)?);
            }
        }
    }
    let max_id = id_by_slug.keys().next_back().copied().unwrap_or(0i64);
    let doc_sequence = if exists("sqlite_sequence")? {
        conn.query_row(
            "SELECT seq FROM sqlite_sequence WHERE name = 'docs'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(max_id)
        .max(max_id)
    } else {
        max_id
    };
    let revision = if exists("wiki_meta")? {
        corpus_revision(&conn)?
    } else {
        0
    };
    Ok(Previous {
        docs,
        doc_sequence,
        revision,
    })
}

fn rebuild_into(
    paths: &DataPaths,
    temporary: &[PathBuf; 3],
    markdown: &BTreeMap<String, FileState>,
    previous: &Previous,
    automatic: bool,
) -> Result<(usize, usize, usize)> {
    let db = WikiDb::open_at(paths.clone(), temporary)?;
    let main = db.main.unchecked_transaction()?;
    let fts = db.fts.unchecked_transaction()?;
    let token = db.token.unchecked_transaction()?;
    if previous.doc_sequence > 0 {
        main.execute(
            "INSERT INTO sqlite_sequence(name, seq) VALUES ('docs', ?)",
            [previous.doc_sequence],
        )?;
    }
    set_meta(&main, "corpus_revision", &previous.revision.to_string())?;
    let mut imported = 0;
    let mut skipped = 0;
    let new: Vec<_> = markdown
        .keys()
        .filter(|slug| !previous.docs.contains_key(*slug))
        .cloned()
        .collect();
    let missing: Vec<_> = previous
        .docs
        .keys()
        .filter(|slug| !markdown.contains_key(*slug))
        .cloned()
        .collect();
    let renames = db.detect_renames(&previous.docs, &new, &missing);
    let mut renamed_sources = BTreeSet::new();
    let known_slug = |slug: &str| previous.docs.contains_key(slug) || renames.contains_key(slug);
    let imports = markdown
        .iter()
        .filter(|(slug, _)| known_slug(slug))
        .chain(markdown.iter().filter(|(slug, _)| !known_slug(slug)));
    for (slug, state) in imports {
        let content = match db.read_document_if_exists(slug) {
            Ok(Some(content)) => content,
            Err(error) if automatic => return Err(error),
            Ok(None) if automatic => anyhow::bail!("document {slug} vanished during recovery"),
            error => {
                eprintln!(
                    "[WARN] skipped {slug}.md: {}",
                    error
                        .err()
                        .map_or_else(|| "file vanished".to_owned(), |e| format!("{e:#}"))
                );
                skipped += 1;
                continue;
            }
        };
        let old = if let Some(old_slug) = renames.get(slug.as_str()) {
            renamed_sources.insert(*old_slug);
            previous.docs.get(*old_slug)
        } else {
            previous.docs.get(slug)
        };
        db.sync_import(
            slug,
            state,
            &content,
            old,
            ImportMode::Rebuild {
                sidecars_authoritative: !automatic,
            },
        )?;
        imported += 1;
    }
    if automatic {
        // Recovery from a damaged derived DB must not discard temporarily
        // unavailable documents. Import source files first, then retain old
        // main rows for the normal two-observation deletion safeguard.
        let old_fts =
            Connection::open_with_flags(&paths.databases()[1], OpenFlags::SQLITE_OPEN_READ_ONLY)
                .ok();
        for (slug, old) in &previous.docs {
            if markdown.contains_key(slug) || renamed_sources.contains(slug.as_str()) {
                continue;
            }
            let mut doc = old.clone();
            doc.title = db.unique_title(&doc.title)?;
            db.persist_document(&mut doc, false)?;
            db.set_doc_tags(doc.id, &doc.tags)?;
            db.set_doc_references(doc.id, &doc.references)?;
            let content = old_fts
                .as_ref()
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT content FROM docs_fts WHERE rowid = ?",
                        params![doc.id],
                        |row| row.get::<_, String>(0),
                    )
                    .ok()
                })
                .unwrap_or_default();
            db.update_fts(doc.id, &doc.title, &content)?;
        }
    }
    let (_, terms) = wiki_language::rebuild_language_token_index(&db.token, &db.main, &db.fts)?;
    db.mark_fts_current()?;
    main.commit()?;
    fts.commit()?;
    token.commit()?;

    let status: String = db
        .main
        .query_row("PRAGMA quick_check", [], |row| row.get(0))?;
    ensure!(
        status == "ok",
        "rebuilt main database failed quick_check: {status}"
    );
    let violation = db.main.prepare("PRAGMA foreign_key_check")?.exists([])?;
    ensure!(
        !violation,
        "rebuilt main database has foreign key violations"
    );
    db.fts
        .execute_batch("INSERT INTO docs_fts(docs_fts) VALUES ('integrity-check')")?;
    for connection in [&db.main, &db.fts, &db.token] {
        checkpoint(connection)?;
    }
    drop(db);
    for path in temporary {
        ensure!(
            family(path).iter().skip(1).all(|related| !related.exists()),
            "temporary database still has uncheckpointed sidecars: {}",
            path.display()
        );
    }
    Ok((imported, skipped, terms as usize))
}

fn family(path: &Path) -> [PathBuf; 4] {
    ["", "-wal", "-shm", "-journal"].map(|extension| {
        let mut related = path.as_os_str().to_os_string();
        related.push(extension);
        related.into()
    })
}

fn remove_family(path: &Path) -> Result<()> {
    for related in family(path) {
        remove_file(&related)?;
    }
    Ok(())
}

fn manifest_path(paths: &DataPaths) -> PathBuf {
    paths.root.join("wiki.db-swap-recovery.json")
}

fn write_manifest(paths: &DataPaths, manifest: &SwapManifest) -> Result<()> {
    write_text_atomic(&manifest_path(paths), &serde_json::to_string(manifest)?)
}

pub(crate) fn recover_database_swap(paths: &DataPaths) -> Result<bool> {
    let path = manifest_path(paths);
    let Some(raw) = read_text(&path)? else {
        return Ok(false);
    };
    let manifest: SwapManifest =
        serde_json::from_str(&raw).context("database swap recovery manifest is unreadable")?;
    ensure!(
        manifest.version == 1,
        "database swap recovery manifest has an unsupported format"
    );
    ensure!(
        safe_component(&manifest.backup_dir),
        "database swap recovery manifest has an invalid backup path"
    );
    ensure!(
        matches!(manifest.phase.as_str(), OLD_MOVING | NEW_INSTALLING),
        "database swap recovery manifest has an invalid phase"
    );
    let backup_root = paths.root.join("db_backups").canonicalize()?;
    let backup = backup_root
        .join(&manifest.backup_dir)
        .canonicalize()
        .context("database swap backup directory is unavailable")?;
    ensure!(
        backup.parent() == Some(&backup_root) && backup.is_dir(),
        "database swap backup directory is unavailable"
    );

    for database in paths.databases() {
        let related = family(&database);
        let has_backup = related
            .iter()
            .any(|file| backup.join(file.file_name().unwrap()).exists());
        for target in related {
            let filename = target.file_name().unwrap();
            let source = backup.join(filename);
            if manifest.phase == OLD_MOVING {
                if source.try_exists()? && !target.try_exists()? {
                    copy_atomic(&source, &target)?;
                }
            } else if source.try_exists()? {
                copy_atomic(&source, &target)?;
            } else if let Some(files) = &manifest.original_files {
                ensure!(
                    !files.contains(&filename.to_string_lossy().into_owned()),
                    "database swap recovery is incomplete; backup for {} is missing",
                    target.display()
                );
                remove_file(&target)?;
            } else if has_backup {
                // Legacy manifests lack the original inventory. The backup
                // family is complete within installing_new, when available.
                remove_file(&target)?;
            }
        }
    }
    remove_file(&path)?;
    Ok(true)
}

fn copy_atomic(source: &Path, target: &Path) -> Result<()> {
    ensure!(
        source.symlink_metadata()?.is_file(),
        "expected a regular backup file: {}",
        source.display()
    );
    let parent = target.parent().context("database target has no parent")?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    io::copy(&mut File::open(source)?, &mut temp)?;
    temp.as_file().sync_all()?;
    temp.persist(target)
        .with_context(|| format!("restore {}", target.display()))?;
    sync_directory(parent)?;
    Ok(())
}

fn replace_databases(paths: &DataPaths, temporary: &[PathBuf; 3]) -> Result<PathBuf> {
    let backup_root = paths.root.join("db_backups");
    fs::create_dir_all(&backup_root)?;
    let prefix = Local::now().format("%Y%m%d-%H%M%S-").to_string();
    let backup = tempfile::Builder::new()
        .prefix(&prefix)
        .tempdir_in(&backup_root)?
        .keep();
    sync_directory(&backup_root)?;
    let destinations = paths.databases();
    let mut originals = BTreeSet::new();
    for database in &destinations {
        for file in family(database) {
            if file.try_exists()? {
                ensure!(
                    file.symlink_metadata()?.is_file(),
                    "expected a regular database file: {}",
                    file.display()
                );
                originals.insert(file.file_name().unwrap().to_string_lossy().into_owned());
            }
        }
    }
    let mut swap = SwapManifest {
        version: 1,
        backup_dir: backup.file_name().unwrap().to_string_lossy().into_owned(),
        phase: OLD_MOVING.to_owned(),
        original_files: Some(originals),
    };
    write_manifest(paths, &swap)?;
    let result = (|| -> Result<()> {
        for database in &destinations {
            for file in family(database) {
                if file.try_exists()? {
                    rename_file(&file, &backup.join(file.file_name().unwrap()))?;
                }
            }
        }
        swap.phase = NEW_INSTALLING.to_owned();
        write_manifest(paths, &swap)?;
        for (source, destination) in temporary.iter().zip(&destinations) {
            rename_file(source, destination)?;
        }
        remove_file(&manifest_path(paths))?;
        Ok(())
    })();
    if let Err(error) = result {
        recover_database_swap(paths).with_context(|| {
            format!("database swap failed ({error:#}) and rollback needs recovery")
        })?;
        return Err(error);
    }
    Ok(backup)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_manifest_recovery_can_retry_after_partial_restore() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let paths = DataPaths::new(&directory)?;
        let backup = paths.root.join("db_backups/legacy");
        fs::create_dir_all(&backup)?;
        for (index, database) in paths.databases().iter().enumerate() {
            fs::write(
                backup.join(database.file_name().unwrap()),
                format!("original{index}"),
            )?;
            fs::write(database, format!("partial{index}"))?;
        }
        fs::create_dir(paths.root.join("wiki_fts.db-shm"))?;
        write_manifest(
            &paths,
            &SwapManifest {
                version: 1,
                backup_dir: "legacy".to_owned(),
                phase: NEW_INSTALLING.to_owned(),
                original_files: None,
            },
        )?;
        assert!(recover_database_swap(&paths).is_err());
        assert!(manifest_path(&paths).exists());
        assert_eq!(fs::read_to_string(paths.root.join("wiki.db"))?, "original0");
        fs::remove_dir(paths.root.join("wiki_fts.db-shm"))?;

        assert!(recover_database_swap(&paths)?);
        assert!(!manifest_path(&paths).exists());
        for (index, database) in paths.databases().iter().enumerate() {
            assert_eq!(fs::read_to_string(database)?, format!("original{index}"));
        }
        Ok(())
    }

    #[test]
    fn recovery_removes_partial_database_with_no_original() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let paths = DataPaths::new(&directory)?;
        let backup = paths.root.join("db_backups/rebuild");
        fs::create_dir_all(&backup)?;
        fs::write(backup.join("wiki.db"), "original")?;
        fs::write(paths.root.join("wiki.db"), "new main")?;
        fs::write(paths.root.join("wiki_fts.db"), "new derived")?;
        write_manifest(
            &paths,
            &SwapManifest {
                version: 1,
                backup_dir: "rebuild".to_owned(),
                phase: NEW_INSTALLING.to_owned(),
                original_files: Some(BTreeSet::from(["wiki.db".to_owned()])),
            },
        )?;
        assert!(recover_database_swap(&paths)?);
        assert_eq!(fs::read_to_string(paths.root.join("wiki.db"))?, "original");
        assert!(!paths.root.join("wiki_fts.db").exists());
        Ok(())
    }

    #[test]
    fn failed_install_restores_the_entire_original_database_family() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let paths = DataPaths::new(&directory)?;
        for (index, database) in paths.databases().iter().enumerate() {
            fs::write(database, format!("original{index}"))?;
        }
        fs::write(paths.root.join("wiki.db-wal"), "pending original WAL pages")?;
        let incoming = ["new-main", "missing-fts", "new-token"].map(|name| paths.root.join(name));
        fs::write(&incoming[0], "main replacement")?;
        fs::write(&incoming[2], "token replacement")?;
        assert!(replace_databases(&paths, &incoming).is_err());
        assert!(!manifest_path(&paths).exists());
        for (index, database) in paths.databases().iter().enumerate() {
            assert_eq!(fs::read_to_string(database)?, format!("original{index}"));
        }
        assert_eq!(
            fs::read_to_string(paths.root.join("wiki.db-wal"))?,
            "pending original WAL pages"
        );
        Ok(())
    }
}
