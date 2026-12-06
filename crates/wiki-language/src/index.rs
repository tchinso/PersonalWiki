use crate::tokenization::{
    TAG_RECOMMEND_MAX_CONTENT_ANALYSIS_CHARS, TAG_RECOMMEND_MAX_TITLE_ANALYSIS_CHARS,
    TokenCounters, bounded_prefix, compute_doc_token_counters, compute_tag_recommendation_idf,
};
use rayon::{ThreadPool, ThreadPoolBuilder, prelude::*};
use rusqlite::{
    Connection, Error, OptionalExtension, Result, functions::FunctionFlags, params,
    params_from_iter,
};
use std::{
    cell::OnceCell,
    collections::{BTreeSet, HashMap},
};

pub(crate) const TOKENIZER_VERSION: &str = "tag-token-v7-korean-suffix-stopwords-bounded-input";
pub(crate) const SQLITE_IN_CLAUSE_CHUNK_SIZE: usize = 400;
const INDEX_BUILD_BATCH_SIZE: usize = 24;

const INSERT_DOC_TOKEN: &str =
    "INSERT INTO language_doc_tokens (doc_id, token, tf, field) VALUES (?1, ?2, ?3, ?4)";

fn index_workers() -> Option<ThreadPool> {
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(4);
    if threads < 2 {
        return None;
    }
    ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(|index| format!("wiki-token-{index}"))
        .build()
        .ok()
}

pub fn ensure_language_token_tables(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS language_doc_tokens (
            doc_id INTEGER NOT NULL,
            token TEXT NOT NULL,
            tf INTEGER NOT NULL,
            field TEXT NOT NULL DEFAULT 'content',
            PRIMARY KEY (doc_id, token, field)
        );
        DROP INDEX IF EXISTS idx_language_doc_tokens_token;
        DROP INDEX IF EXISTS idx_language_doc_tokens_token_tf;
        DROP INDEX IF EXISTS idx_language_doc_tokens_token_doc;
        DROP INDEX IF EXISTS idx_language_doc_tokens_doc_id;
        CREATE INDEX IF NOT EXISTS idx_language_doc_tokens_token_doc_tf
            ON language_doc_tokens(token, doc_id, tf);
        CREATE TABLE IF NOT EXISTS language_doc_norms (
            doc_id INTEGER PRIMARY KEY,
            norm REAL NOT NULL,
            token_count INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS language_token_stats (
            token TEXT PRIMARY KEY,
            df INTEGER NOT NULL,
            idf REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS language_index_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );",
    )
}

fn atomic_index_update<T>(conn: &Connection, update: impl FnOnce() -> Result<T>) -> Result<T> {
    // This savepoint also works inside a transaction coordinated by storage.
    conn.execute_batch("SAVEPOINT wiki_language_index_update")?;
    match update().and_then(|result| {
        conn.execute_batch("RELEASE wiki_language_index_update")?;
        Ok(result)
    }) {
        Ok(result) => Ok(result),
        Err(error) => {
            conn.execute_batch(
                "ROLLBACK TO wiki_language_index_update; RELEASE wiki_language_index_update",
            )?;
            Err(error)
        }
    }
}

pub(crate) fn language_meta(conn: &Connection, key: &str) -> Result<Option<String>> {
    conn.prepare_cached("SELECT value FROM language_index_meta WHERE key = ?1")?
        .query_row([key], |row| row.get(0))
        .optional()
}

fn stored_doc_count(conn: &Connection) -> Result<Option<i64>> {
    Ok(language_meta(conn, "total_docs")?.and_then(|value| value.parse().ok()))
}

fn set_meta(conn: &Connection, key: &str, value: impl rusqlite::ToSql) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO language_index_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )?
    .execute(params![key, value])?;
    Ok(())
}

pub(crate) fn main_doc_count(conn: &Connection) -> Result<i64> {
    conn.prepare_cached("SELECT COUNT(*) FROM docs")?
        .query_row([], |row| row.get(0))
}

pub fn build_language_index_source_signature(conn: &Connection) -> Result<String> {
    let revision = conn
        .query_row(
            "SELECT value FROM wiki_meta WHERE key = 'corpus_revision'",
            [],
            |row| row.get::<_, String>(0),
        )
        .optional();
    match revision {
        Ok(Some(revision)) => return Ok(format!("corpus-v1|{revision}")),
        Ok(None) => {}
        Err(Error::SqliteFailure(_, Some(message)))
            if message.contains("no such table: wiki_meta") => {}
        Err(error) => return Err(error),
    }

    conn.query_row(
        "SELECT COUNT(*), COALESCE(MAX(updated_at), ''), COALESCE(SUM(id), 0),
                COALESCE(SUM(LENGTH(title)), 0), COALESCE(SUM(LENGTH(slug)), 0)
         FROM docs",
        [],
        |row| {
            let count: i64 = row.get(0)?;
            let updated: String = row.get(1)?;
            let ids: i64 = row.get(2)?;
            let titles: i64 = row.get(3)?;
            let slugs: i64 = row.get(4)?;
            Ok(format!("docs-v1|{count}|{updated}|{ids}|{titles}|{slugs}"))
        },
    )
}

fn update_source_meta(token: &Connection, main: &Connection, total_docs: i64) -> Result<()> {
    set_meta(token, "total_docs", total_docs)?;
    set_meta(token, "tokenizer_version", TOKENIZER_VERSION)?;
    set_meta(
        token,
        "source_signature",
        build_language_index_source_signature(main)?,
    )
}

pub(crate) fn idf_is_current(conn: &Connection, total_docs: i64) -> Result<bool> {
    let idf_docs = language_meta(conn, "idf_total_docs")?.and_then(|value| value.parse().ok());
    Ok(idf_docs == Some(total_docs))
}

fn register_idf(conn: &Connection) -> Result<()> {
    conn.create_scalar_function(
        "wiki_language_idf",
        2,
        FunctionFlags::SQLITE_UTF8
            | FunctionFlags::SQLITE_DETERMINISTIC
            | FunctionFlags::SQLITE_INNOCUOUS,
        |context| {
            Ok(compute_tag_recommendation_idf(
                context.get(0)?,
                context.get(1)?,
            ))
        },
    )
}

fn register_sqrt(conn: &Connection) -> Result<()> {
    conn.create_scalar_function(
        "wiki_language_sqrt",
        1,
        FunctionFlags::SQLITE_UTF8
            | FunctionFlags::SQLITE_DETERMINISTIC
            | FunctionFlags::SQLITE_INNOCUOUS,
        |context| Ok(context.get::<f64>(0)?.sqrt()),
    )
}

pub(crate) fn placeholders(count: usize) -> String {
    vec!["?"; count].join(",")
}

fn existing_tokens(conn: &Connection, doc_id: i64) -> Result<BTreeSet<String>> {
    let mut query =
        conn.prepare_cached("SELECT DISTINCT token FROM language_doc_tokens WHERE doc_id = ?1")?;
    query.query_map([doc_id], |row| row.get(0))?.collect()
}

fn write_doc_tokens(
    insert: &mut rusqlite::CachedStatement<'_>,
    doc_id: i64,
    counters: &TokenCounters,
) -> Result<()> {
    for (field, counter) in [("title", &counters.title), ("content", &counters.content)] {
        for (token, tf) in counter {
            insert.execute(params![doc_id, token, tf, field])?;
        }
    }
    Ok(())
}

fn update_df(conn: &Connection, removed: &BTreeSet<&str>, added: &BTreeSet<&str>) -> Result<()> {
    if !removed.is_empty() {
        let mut decrement =
            conn.prepare_cached("UPDATE language_token_stats SET df = df - 1 WHERE token = ?1")?;
        let mut prune =
            conn.prepare_cached("DELETE FROM language_token_stats WHERE token = ?1 AND df <= 0")?;
        for term in removed {
            decrement.execute([term])?;
            prune.execute([term])?;
        }
    }
    if !added.is_empty() {
        let mut increment = conn.prepare_cached(
            "INSERT INTO language_token_stats (token, df, idf) VALUES (?1, 1, 0.0)
             ON CONFLICT(token) DO UPDATE SET df = df + 1",
        )?;
        for term in added {
            increment.execute([term])?;
        }
    }
    Ok(())
}

fn recompute_all_idfs(conn: &Connection, total_docs: i64) -> Result<()> {
    register_idf(conn)?;
    conn.execute(
        "UPDATE language_token_stats SET idf = wiki_language_idf(?1, df)",
        [total_docs],
    )?;
    Ok(())
}

fn recompute_idfs_for_tokens(conn: &Connection, total_docs: i64, terms: &[&str]) -> Result<()> {
    if !terms.is_empty() {
        register_idf(conn)?;
        let mut update = conn.prepare_cached(
            "UPDATE language_token_stats SET idf = wiki_language_idf(?1, df) WHERE token = ?2",
        )?;
        for term in terms {
            update.execute(params![total_docs, term])?;
        }
    }
    Ok(())
}

fn doc_ids_for_tokens(conn: &Connection, terms: &[&str]) -> Result<BTreeSet<i64>> {
    let mut ids = BTreeSet::new();
    for chunk in terms.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        let mut query = conn.prepare_cached(&format!(
            "SELECT DISTINCT doc_id FROM language_doc_tokens WHERE token IN ({})",
            placeholders(chunk.len())
        ))?;
        for id in query.query_map(params_from_iter(chunk), |row| row.get(0))? {
            ids.insert(id?);
        }
    }
    Ok(ids)
}

fn set_norm_count(conn: &Connection) -> Result<()> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM language_doc_norms", [], |row| {
        row.get(0)
    })?;
    set_meta(conn, "doc_norm_count", count)
}

fn write_norms(conn: &Connection, doc_ids: &[i64]) -> Result<()> {
    let id_list = placeholders(doc_ids.len());
    let mut delete = conn.prepare_cached(&format!(
        "DELETE FROM language_doc_norms WHERE doc_id IN ({id_list})"
    ))?;
    delete.execute(params_from_iter(doc_ids))?;
    let mut write = conn.prepare_cached(&format!(
        "INSERT INTO language_doc_norms (doc_id, norm, token_count)
         SELECT doc_id, wiki_language_sqrt(SUM(value * value)), COUNT(*)
         FROM (
             SELECT l.doc_id, l.token, SUM(l.tf) * s.idf AS value
             FROM language_doc_tokens l
             JOIN language_token_stats s ON s.token = l.token
             WHERE l.doc_id IN ({id_list})
             GROUP BY l.doc_id, l.token
         ) weighted
         GROUP BY doc_id"
    ))?;
    write.execute(params_from_iter(doc_ids))?;
    Ok(())
}

fn recompute_norms_for_docs(conn: &Connection, doc_ids: BTreeSet<i64>) -> Result<()> {
    register_sqrt(conn)?;
    let ids: Vec<_> = doc_ids.into_iter().collect();
    for chunk in ids.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        write_norms(conn, chunk)?;
    }
    set_norm_count(conn)
}

fn recompute_all_norms(conn: &Connection) -> Result<()> {
    register_sqrt(conn)?;
    conn.execute("DELETE FROM language_doc_norms", [])?;
    let mut docs =
        conn.prepare("SELECT DISTINCT doc_id FROM language_doc_tokens ORDER BY doc_id")?;
    let mut ids = docs.query_map([], |row| row.get::<_, i64>(0))?;
    loop {
        let chunk: Vec<_> = ids
            .by_ref()
            .take(SQLITE_IN_CLAUSE_CHUNK_SIZE)
            .collect::<Result<_>>()?;
        if chunk.is_empty() {
            break;
        }
        write_norms(conn, &chunk)?;
    }
    set_norm_count(conn)
}

pub fn language_doc_norms_need_refresh(conn: &Connection, thorough: bool) -> Result<bool> {
    ensure_language_token_tables(conn)?;
    let norm_docs: i64 = conn.query_row("SELECT COUNT(*) FROM language_doc_norms", [], |row| {
        row.get(0)
    })?;
    let stored_count = language_meta(conn, "doc_norm_count")?.and_then(|value| value.parse().ok());
    if stored_count != Some(norm_docs) {
        return Ok(true);
    }
    if !thorough {
        return Ok(false);
    }
    let token_docs: i64 = conn.query_row(
        "SELECT COUNT(DISTINCT doc_id) FROM language_doc_tokens",
        [],
        |row| row.get(0),
    )?;
    Ok(token_docs != norm_docs)
}

fn refresh_index_stats(
    token: &Connection,
    main: &Connection,
    doc_id: i64,
    affected_terms: Vec<&str>,
    refresh_idf: bool,
) -> Result<()> {
    if !refresh_idf {
        // A deferred update can change a document's norm even when the total
        // remains unchanged. A read before finalization must use current IDFs.
        return set_meta(token, "idf_total_docs", "");
    }

    let total_docs = main_doc_count(main)?;
    let mut affected_ids = BTreeSet::from([doc_id]);
    if stored_doc_count(token)? != Some(total_docs) {
        // A subsequent create/delete may bring the count back to a stale
        // generation's value. Clear it explicitly instead of relying on
        // unequal counts to mark persisted IDFs and norms as stale.
        set_meta(token, "idf_total_docs", "")?;
    } else if idf_is_current(token, total_docs)? {
        recompute_idfs_for_tokens(token, total_docs, &affected_terms)?;
        affected_ids.extend(doc_ids_for_tokens(token, &affected_terms)?);
    }
    recompute_norms_for_docs(token, affected_ids)?;

    // A mutation must not disguise an obsolete tokenizer before startup's
    // full rebuild check. An initialized compatible index keeps its metadata.
    if language_meta(token, "tokenizer_version")?.as_deref() == Some(TOKENIZER_VERSION) {
        update_source_meta(token, main, total_docs)?;
    }
    Ok(())
}

pub fn upsert_language_doc_tokens(
    token: &Connection,
    main: &Connection,
    doc_id: i64,
    title: &str,
    content: &str,
    refresh_idf: bool,
) -> Result<()> {
    let counters = compute_doc_token_counters(title, content);
    atomic_index_update(token, || {
        let old = existing_tokens(token, doc_id)?;
        let old: BTreeSet<&str> = old.iter().map(String::as_str).collect();
        let new: BTreeSet<&str> = counters
            .title
            .keys()
            .chain(counters.content.keys())
            .map(String::as_str)
            .collect();
        let removed = old.difference(&new).copied().collect();
        let added = new.difference(&old).copied().collect();
        update_df(token, &removed, &added)?;
        token.execute(
            "DELETE FROM language_doc_tokens WHERE doc_id = ?1",
            [doc_id],
        )?;
        write_doc_tokens(
            &mut token.prepare_cached(INSERT_DOC_TOKEN)?,
            doc_id,
            &counters,
        )?;
        refresh_index_stats(
            token,
            main,
            doc_id,
            removed.union(&added).copied().collect(),
            refresh_idf,
        )
    })
}

pub fn delete_language_doc_tokens(
    token: &Connection,
    main: &Connection,
    doc_id: i64,
    refresh_idf: bool,
) -> Result<()> {
    atomic_index_update(token, || {
        let old = existing_tokens(token, doc_id)?;
        let removed: BTreeSet<&str> = old.iter().map(String::as_str).collect();
        update_df(token, &removed, &BTreeSet::new())?;
        token.execute(
            "DELETE FROM language_doc_tokens WHERE doc_id = ?1",
            [doc_id],
        )?;
        refresh_index_stats(
            token,
            main,
            doc_id,
            removed.into_iter().collect(),
            refresh_idf,
        )
    })
}

pub fn finalize_language_token_batch(token: &Connection, main: &Connection) -> Result<()> {
    atomic_index_update(token, || {
        ensure_language_token_tables(token)?;
        let total_docs = main_doc_count(main)?;
        recompute_all_idfs(token, total_docs)?;
        recompute_all_norms(token)?;
        update_source_meta(token, main, total_docs)?;
        set_meta(token, "idf_total_docs", total_docs)
    })
}

fn fts_content(fts: &Connection, doc_ids: &[i64]) -> Result<HashMap<i64, String>> {
    let mut query = fts.prepare_cached(&format!(
        "SELECT rowid, COALESCE(content, '') FROM docs_fts WHERE rowid IN ({})",
        placeholders(doc_ids.len())
    ))?;
    query
        .query_map(params_from_iter(doc_ids), |row| {
            let content = row.get_ref(1)?.as_str().map_err(|error| {
                Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(error))
            })?;
            Ok((
                row.get(0)?,
                bounded_prefix(content, TAG_RECOMMEND_MAX_CONTENT_ANALYSIS_CHARS).to_owned(),
            ))
        })?
        .collect()
}

fn token_count(token: &Connection) -> Result<i64> {
    token.query_row("SELECT COUNT(*) FROM language_token_stats", [], |row| {
        row.get(0)
    })
}

pub fn rebuild_language_token_index(
    token: &Connection,
    main: &Connection,
    fts: &Connection,
) -> Result<(i64, i64)> {
    atomic_index_update(token, || {
        ensure_language_token_tables(token)?;
        token.execute_batch("DELETE FROM language_doc_tokens; DELETE FROM language_token_stats")?;

        let total_docs = main_doc_count(main)?;
        let mut docs = main.prepare("SELECT id, COALESCE(title, '') FROM docs ORDER BY id")?;
        let mut rows = docs.query_map([], |row| {
            let title: String = row.get(1)?;
            Ok((
                row.get::<_, i64>(0)?,
                bounded_prefix(&title, TAG_RECOMMEND_MAX_TITLE_ANALYSIS_CHARS).to_owned(),
            ))
        })?;
        let mut insert = token.prepare_cached(INSERT_DOC_TOKEN)?;
        let workers = OnceCell::new();
        loop {
            let titles: Vec<_> = rows
                .by_ref()
                .take(INDEX_BUILD_BATCH_SIZE)
                .collect::<Result<_>>()?;
            if titles.is_empty() {
                break;
            }
            let ids: Vec<_> = titles.iter().map(|(id, _)| *id).collect();
            let contents = fts_content(fts, &ids)?;
            let compute = |(id, title): &(i64, String)| {
                compute_doc_token_counters(title, contents.get(id).map_or("", String::as_str))
            };
            let source_bytes = contents.values().map(String::len).sum::<usize>();
            let counters: Vec<TokenCounters> = if source_bytes >= 32_768
                && ids.len() > 1
                && let Some(pool) = workers.get_or_init(index_workers)
            {
                pool.install(|| titles.par_iter().map(compute).collect())
            } else {
                titles.iter().map(compute).collect()
            };
            for (id, counters) in ids.into_iter().zip(counters) {
                write_doc_tokens(&mut insert, id, &counters)?;
            }
        }

        // SQLite computes DF from persisted rows through the covering index.
        // This requires no complete vocabulary in application memory.
        token.execute(
            "INSERT INTO language_token_stats (token, df, idf)
             SELECT token, COUNT(DISTINCT doc_id), 0.0
             FROM language_doc_tokens GROUP BY token",
            [],
        )?;
        recompute_all_idfs(token, total_docs)?;
        recompute_all_norms(token)?;
        update_source_meta(token, main, total_docs)?;
        set_meta(token, "idf_total_docs", total_docs)?;
        set_meta(
            token,
            "last_rebuild_at",
            chrono::Local::now().format("%Y-%m-%dT%H:%M:%S").to_string(),
        )?;
        Ok((total_docs, token_count(token)?))
    })
}

pub fn language_token_index_needs_rebuild(token: &Connection, main: &Connection) -> Result<bool> {
    ensure_language_token_tables(token)?;
    if language_meta(token, "tokenizer_version")?.as_deref() != Some(TOKENIZER_VERSION)
        || stored_doc_count(token)? != Some(main_doc_count(main)?)
    {
        return Ok(true);
    }
    let signature = build_language_index_source_signature(main)?;
    Ok(language_meta(token, "source_signature")?.as_deref() != Some(signature.as_str()))
}

pub fn ensure_language_token_index_current(
    token: &Connection,
    main: &Connection,
    fts: &Connection,
) -> Result<(bool, i64, i64)> {
    if language_token_index_needs_rebuild(token, main)? {
        let (docs, tokens) = rebuild_language_token_index(token, main, fts)?;
        return Ok((true, docs, tokens));
    }
    let refreshed = language_doc_norms_need_refresh(token, false)?;
    if refreshed {
        atomic_index_update(token, || recompute_all_norms(token))?;
    }
    Ok((refreshed, main_doc_count(main)?, token_count(token)?))
}
