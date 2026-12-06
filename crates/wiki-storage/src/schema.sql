CREATE TABLE IF NOT EXISTS docs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL COLLATE NOCASE UNIQUE,
    slug TEXT NOT NULL UNIQUE,
    file_path TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    content_mtime_ns INTEGER NOT NULL DEFAULT 0,
    content_size INTEGER NOT NULL DEFAULT -1
);
CREATE TABLE IF NOT EXISTS wiki_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT OR IGNORE INTO wiki_meta (key, value) VALUES ('corpus_revision', '0');
CREATE TABLE IF NOT EXISTS tags (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL COLLATE NOCASE UNIQUE
);
CREATE TABLE IF NOT EXISTS doc_tags (
    doc_id INTEGER NOT NULL,
    tag_id INTEGER NOT NULL,
    PRIMARY KEY (doc_id, tag_id),
    FOREIGN KEY (doc_id) REFERENCES docs (id) ON DELETE CASCADE,
    FOREIGN KEY (tag_id) REFERENCES tags (id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS doc_references (
    source_doc_id INTEGER NOT NULL,
    ref_type TEXT NOT NULL CHECK (ref_type IN ('link', 'template')),
    raw_target TEXT NOT NULL,
    target_title_key TEXT NOT NULL,
    target_slug_key TEXT NOT NULL,
    PRIMARY KEY (source_doc_id, ref_type, raw_target),
    FOREIGN KEY (source_doc_id) REFERENCES docs (id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_docs_updated_title ON docs (updated_at DESC, title COLLATE NOCASE);
CREATE INDEX IF NOT EXISTS idx_docs_slug_nocase ON docs (slug COLLATE NOCASE);
CREATE INDEX IF NOT EXISTS idx_doc_tags_tag_doc ON doc_tags (tag_id, doc_id);
CREATE INDEX IF NOT EXISTS idx_doc_refs_title_lookup ON doc_references (target_title_key, source_doc_id, ref_type);
CREATE INDEX IF NOT EXISTS idx_doc_refs_slug_lookup ON doc_references (target_slug_key, source_doc_id, ref_type);
DROP INDEX IF EXISTS idx_docs_slug;
DROP INDEX IF EXISTS idx_doc_tags_tag_id;
DROP INDEX IF EXISTS idx_doc_refs_title_key;
DROP INDEX IF EXISTS idx_doc_refs_slug_key;
DROP INDEX IF EXISTS idx_doc_refs_source;
DROP TABLE IF EXISTS docs_fts;
