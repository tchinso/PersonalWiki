use std::fs;

use anyhow::Result;
use rusqlite::params;
use wiki_storage::{WikiStore, parse_tags, rebuild_databases, slugify};

#[test]
fn database_lock_and_durability_settings_are_explicit() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    assert!(
        WikiStore::open(&directory)
            .err()
            .unwrap()
            .to_string()
            .contains("이미 다른 프로세스")
    );
    assert!(rebuild_databases(&directory).is_err());
    store.read(|db| {
        for (connection, mode, keys) in [(&db.main, 2, 1), (&db.fts, 1, 0), (&db.token, 1, 0)] {
            assert_eq!(
                connection.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?,
                mode
            );
            assert_eq!(
                connection.query_row("PRAGMA foreign_keys", [], |r| r.get::<_, i64>(0))?,
                keys
            );
            assert_eq!(
                connection.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, i64>(0))?,
                5000
            );
            assert_eq!(
                connection.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))?,
                "wal"
            );
        }
        Ok(())
    })?;
    drop(store);
    WikiStore::open(&directory)?;
    Ok(())
}

#[test]
fn mutation_indexes_and_unicode_assets_stay_compatible() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    let original = store.write(|db| {
        db.create(
            "카페 Ｗｉｋｉ",
            "kiwi <em>juice</em>\r\r\n[[Home]]\r\n",
            &parse_tags("Korean, fruit, KOREAN"),
        )
    })?;
    assert_eq!(original.slug, "카페-wiki");
    assert_eq!(original.references.links, vec!["Home"]);
    assert!(directory.path().join("doc/json/카페-wiki.json").is_file());
    store.read(|db| {
        assert_eq!(
            db.read_document(&original.slug)?,
            "kiwi <em>juice</em>\n[[Home]]\n"
        );
        assert_eq!(db.find_backlinks("home")?[0].reasons, vec!["link"]);
        assert_eq!(
            db.resolve_reference("카페 Ｗｉｋｉ")?.as_deref(),
            Some("카페-wiki")
        );
        let (hits, error) = db.search("kiwi OR fruit", 100)?;
        assert!(error.is_none());
        assert_eq!(hits[0].slug, original.slug);
        assert_eq!(hits[0].matched_tags, vec!["fruit"]);
        assert!(hits[0].excerpt.contains("<mark>kiwi</mark> <em>"));
        assert!(
            hits[0]
                .html_excerpt()
                .contains("<mark>kiwi</mark> &lt;em&gt;")
        );
        assert!(db.search("\"", 100)?.1.is_some());
        Ok(())
    })?;
    let renamed = store.write(|db| {
        db.update(
            &original,
            "日本語",
            "# Edited\napricot",
            &parse_tags("Two, #tag"),
        )
    })?;
    assert_eq!(renamed.id, original.id);
    assert_eq!(renamed.created_at, original.created_at);
    assert!(!directory.path().join("doc/카페-wiki.md").exists());
    assert!(directory.path().join("doc/日本語.md").is_file());
    store.read(|db| {
        assert!(db.find_backlinks("home")?.is_empty());
        assert!(db.search("kiwi", 100)?.0.is_empty());
        assert!(db.search("apricot AND Two", 100)?.0.is_empty());
        assert_eq!(
            db.search("apricot OR Two", 100)?.0[0].matched_tags,
            vec!["Two"]
        );
        Ok(())
    })?;
    store.write(|db| db.delete(&renamed))?;
    store.read(|db| {
        assert!(db.fetch_doc("日本語")?.is_none());
        assert!(db.search("apricot", 100)?.0.is_empty());
        assert!(!directory.path().join("doc/日本語.md").exists());
        assert!(!directory.path().join("doc/json/日本語.json").exists());
        Ok(())
    })?;
    assert_eq!(slugify("Straße 😀 Ｂ "), "straße-b");
    assert_eq!(
        parse_tags("café, Straße, STRASSE, CafÉ, Καφές, καφέσ"),
        ["café", "Straße", "Καφές"]
    );
    Ok(())
}

#[test]
fn interrupted_derived_index_and_equal_count_mismatch_are_repaired() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    let doc = store.write(|db| db.create("Orchard", "mango pineapple", &[]))?;
    store.read(|db| {
        db.fts
            .execute("DELETE FROM docs_fts WHERE rowid = ?", [doc.id])?;
        db.fts.execute(
            "INSERT INTO docs_fts(rowid,title,content) VALUES (1000,'orphan','junk')",
            [],
        )?;
        Ok(())
    })?;
    let stats = store.write(|db| db.sync())?;
    assert_eq!((stats.fts_missing, stats.fts_orphan), (1, 1));
    store.read(|db| {
        assert_eq!(db.search("pineapple", 100)?.0[0].slug, doc.slug);
        let orphaned = db.fts.query_row(
            "SELECT EXISTS(SELECT 1 FROM docs_fts WHERE rowid = 1000)",
            [],
            |r| r.get::<_, bool>(0),
        )?;
        assert!(!orphaned);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn external_rename_preserves_id_and_missing_file_observations() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    let doc = store.write(|db| {
        db.create(
            "Berry Plant",
            "Original external content",
            &parse_tags("Plant, Fruit"),
        )
    })?;
    drop(store);

    let files = directory.path().join("doc");
    fs::rename(files.join("berry-plant.md"), files.join("外部.md"))?;
    fs::rename(
        files.join("json/berry-plant.json"),
        files.join("json/外部.json"),
    )?;
    fs::write(files.join("外部.md"), "Changed external content")?;
    let store = WikiStore::open(&directory)?;
    store.read(|db| {
        let renamed = db.fetch_doc("外部")?.unwrap();
        assert_eq!(renamed.id, doc.id);
        assert_eq!(renamed.tags, doc.tags);
        assert!(db.fetch_doc(&doc.slug)?.is_none());
        assert_eq!(db.search("changed", 100)?.0[0].slug, "外部");
        Ok(())
    })?;
    drop(store);
    fs::remove_file(files.join("外部.md"))?;
    let store = WikiStore::open(&directory)?;
    store.read(|db| {
        assert!(db.fetch_doc("外部")?.is_some());
        assert_eq!(db.search("changed", 100)?.0[0].slug, "外部");
        Ok(())
    })?;
    drop(store);
    WikiStore::open(&directory)?.read(|db| {
        assert!(db.fetch_doc("外部")?.is_none());
        assert!(db.search("changed", 100)?.0.is_empty());
        Ok(())
    })?;
    Ok(())
}

#[test]
fn rebuild_checkpoints_and_keeps_existing_document_ids() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    let doc =
        store.write(|db| db.create("Zebra", "custom zebra document", &parse_tags("Animals")))?;
    drop(store);
    fs::write(
        directory.path().join("doc/aaa.md"),
        "# New document\n\nNewly added.",
    )?;

    let result = rebuild_databases(&directory)?;
    assert_eq!((result.imported, result.skipped), (3, 0));
    assert!(result.backup_dir.join("wiki.db").is_file());
    for name in [
        "wiki.rebuild.db",
        "wiki_fts.rebuild.db",
        "wiki_token.rebuild.db",
    ] {
        for extension in ["", "-wal", "-shm", "-journal"] {
            assert!(!directory.path().join(format!("{name}{extension}")).exists());
        }
    }
    WikiStore::open(&directory)?.read(|db| {
        let restored = db.fetch_doc("zebra")?.unwrap();
        assert_eq!(restored.id, doc.id);
        assert_eq!(restored.created_at, doc.created_at);
        assert_eq!(restored.updated_at, doc.updated_at);
        assert_eq!(restored.tags, doc.tags);
        assert!(db.fetch_doc("aaa")?.unwrap().id > restored.id);
        assert_eq!(
            db.fts.query_row(
                "SELECT content FROM docs_fts WHERE rowid = ?",
                params![doc.id],
                |r| r.get::<_, String>(0)
            )?,
            "custom zebra document"
        );
        Ok(())
    })?;
    Ok(())
}

#[test]
fn startup_repair_after_corrupt_fts_keeps_primary_metadata() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    let original =
        store.write(|db| db.create("Rebuild", "a rare quokka example", &parse_tags("rare")))?;
    drop(store);
    fs::write(directory.path().join("wiki_fts.db"), b"invalid SQLite file")?;
    let repaired = WikiStore::open(&directory)?;
    repaired.read(|db| {
        let saved = db.fetch_doc(&original.slug)?.unwrap();
        assert_eq!(saved.id, original.id);
        assert_eq!(saved.created_at, original.created_at);
        assert_eq!(saved.updated_at, original.updated_at);
        assert_eq!(saved.meta, original.meta);
        assert_eq!(saved.tags, original.tags);
        assert_eq!(db.search("quokka", 100)?.0[0].slug, original.slug);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn missing_directory_divergence_keeps_known_rows_and_legacy_staged_assets() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let doc = directory.path().join("doc");
    fs::create_dir(&doc)?;
    for id in 0..55 {
        fs::write(doc.join(format!("{id}.md")), format!("Known content {id}"))?;
    }
    let legacy_stage = doc.join(".legacy.md.delete-123-0.tmp");
    fs::write(&legacy_stage, "recoverable legacy data")?;
    let unrelated = doc.join(".editor-recovery.tmp");
    fs::write(&unrelated, "other application's autosave")?;
    let stale = doc.join(".personalwiki-write-a7Zc21.tmp");
    fs::write(&stale, "uncommitted temp write")?;
    let store = WikiStore::open(&directory)?;
    store.read(|db| {
        assert_eq!(db.total_docs()?, 55);
        Ok(())
    })?;
    drop(store);
    assert!(!stale.exists());
    assert!(legacy_stage.exists());
    assert!(unrelated.exists());
    for id in 0..52 {
        fs::remove_file(doc.join(format!("{id}.md")))?;
    }
    for _ in 0..2 {
        WikiStore::open(&directory)?.read(|db| {
            assert_eq!(db.total_docs()?, 55);
            assert!(db.fetch_doc("1")?.is_some());
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn bulk_external_renames_preserve_document_identity() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let files = directory.path().join("doc");
    fs::create_dir(&files)?;
    for index in 0..26 {
        fs::write(
            files.join(format!("old-{index}.md")),
            format!("# Article {index}"),
        )?;
    }
    let store = WikiStore::open(&directory)?;
    let before = store.read(|db| db.list_docs(None, 0))?;
    drop(store);
    for doc in &before {
        let renamed = doc.slug.replace("old-", "new-");
        fs::rename(
            files.join(format!("{}.md", doc.slug)),
            files.join(format!("{renamed}.md")),
        )?;
        fs::rename(
            files.join(format!("json/{}.json", doc.slug)),
            files.join(format!("json/{renamed}.json")),
        )?;
    }
    for _ in 0..2 {
        WikiStore::open(&directory)?.read(|db| {
            assert_eq!(db.total_docs()?, 26);
            for doc in &before {
                let renamed = db.fetch_doc(&doc.slug.replace("old-", "new-"))?.unwrap();
                assert_eq!((renamed.id, &renamed.title), (doc.id, &doc.title));
            }
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn missing_source_is_protected_and_orphan_sidecar_survives_recreation() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    let doc = store.write(|db| db.create("Keep", "stored text", &[]))?;
    let file = directory.path().join("doc/keep.md");
    let sidecar = directory.path().join("doc/json/keep.json");
    let original_meta = fs::read(&sidecar)?;
    fs::remove_file(&file)?;
    store.write(|db| {
        let error = db.update(&doc, "Retitled", "new text", &[]).unwrap_err();
        assert!(error.is::<wiki_storage::DocumentSourceMissing>());
        assert_eq!(db.search("stored", 10)?.0[0].slug, "keep");
        Ok(())
    })?;
    assert!(!file.exists());
    drop(store);
    drop(WikiStore::open(&directory)?);
    WikiStore::open(&directory)?.write(|db| {
        assert!(db.fetch_doc("keep")?.is_none());
        let recreated = db.create("Keep", "new body", &[])?;
        assert_eq!(recreated.slug, "keep-2");
        assert_eq!(fs::read(&sidecar)?, original_meta);
        Ok(())
    })
}

#[test]
fn bulk_reference_resolution_keeps_first_casefolded_lookup_and_slug_fallback() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = WikiStore::open(&directory)?;
    store.write(|db| {
        db.create("Straße", "German page", &[])?;
        db.create("STRASSE", "English page", &[])?;
        db.create("An ordinary title!", "Slug fallback", &[])?;
        Ok(())
    })?;
    store.read(|db| {
        let missing = (0..405)
            .map(|index| format!("Missing {index}"))
            .collect::<Vec<_>>();
        let refs = missing.iter().map(String::as_str).chain([
            "  Straße ",
            "STRASSE",
            "an-ordinary-title",
            "",
        ]);
        let resolved = db.bulk_resolve_references(refs)?;
        assert_eq!(resolved.len(), 407);
        assert_eq!(resolved["strasse"].as_deref(), Some("straße"));
        assert_eq!(
            resolved["an-ordinary-title"].as_deref(),
            Some("an-ordinary-title")
        );
        assert_eq!(resolved["missing 404"], None);
        let different_order = db.bulk_resolve_references(["STRASSE", "Straße"])?;
        assert_eq!(different_order["strasse"].as_deref(), Some("strasse"));
        let plan: String = db.main.query_row(
            "EXPLAIN QUERY PLAN SELECT slug FROM docs WHERE slug COLLATE NOCASE IN (?,?)",
            ["missing", "other"],
            |row| row.get(3),
        )?;
        assert!(
            plan.contains("SEARCH") && plan.contains("idx_docs_slug_nocase"),
            "{plan}"
        );
        Ok(())
    })?;
    Ok(())
}
