use crate::{
    casefold,
    index::{
        SQLITE_IN_CLAUSE_CHUNK_SIZE, build_language_index_source_signature, idf_is_current,
        main_doc_count, placeholders,
    },
    tokenization::{compute_doc_token_counters, compute_tag_recommendation_idf, ranked_items},
};
use lru::LruCache;
use rusqlite::{Connection, Error, ErrorCode, Result, params, params_from_iter, types::Value};
use std::{
    cmp::Reverse,
    collections::{BTreeSet, HashMap, HashSet},
    num::NonZeroUsize,
    sync::{LazyLock, Mutex},
};

pub const TAG_RECOMMEND_LIMIT: usize = 25;
const SIMILAR_DOC_LIMIT: usize = 30;
const RANK_WEIGHT_EXPONENT: f64 = 1.7;
const FTS_CANDIDATE_LIMIT: i64 = 250;
const FTS_MAX_QUERY_TERMS: usize = 50;
const TOKEN_DB_MAX_QUERY_TERMS: usize = 50;
const TOKEN_DB_CANDIDATE_LIMIT: i64 = 500;
const TOKEN_DB_MAX_DF_RATIO: f64 = 0.20;
const MIN_CANDIDATE_FALLBACK: usize = 50;
const FULL_SCAN_MAX_DOCS: i64 = 1000;
const QUERY_VECTOR_MAX_TOKENS: usize = 256;
const SCORE_DOC_LIMIT: usize = 750;
const CACHE_MAX_ENTRIES: usize = 128;

pub struct RecommendationRequest<'a> {
    pub title: &'a str,
    pub content: &'a str,
    pub current_slug: &'a str,
    pub existing_tags: &'a [String],
    pub limit: usize,
}

#[derive(Hash, PartialEq, Eq)]
struct CacheKey {
    source_signature: String,
    digest: blake3::Hash,
    current_slug: String,
    excluded: Vec<String>,
    limit: usize,
}

struct CacheState {
    generation: u64,
    results: LruCache<CacheKey, Vec<String>>,
}

pub struct RecommendationCache(Mutex<CacheState>);

impl Default for RecommendationCache {
    fn default() -> Self {
        Self(Mutex::new(CacheState {
            generation: 0,
            results: LruCache::new(NonZeroUsize::new(CACHE_MAX_ENTRIES).unwrap()),
        }))
    }
}

impl RecommendationCache {
    pub fn invalidate(&self) {
        let mut cache = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.generation = cache.generation.wrapping_add(1);
        cache.results.clear();
    }

    pub fn recommend_tags(
        &self,
        main: &Connection,
        fts: &Connection,
        token: &Connection,
        request: RecommendationRequest<'_>,
    ) -> Result<Vec<String>> {
        if request.limit == 0 {
            return Ok(Vec::new());
        }
        let source_signature = build_language_index_source_signature(main)?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(&(request.title.len() as u64).to_le_bytes());
        hasher.update(request.title.as_bytes());
        hasher.update(request.content.as_bytes());
        let mut excluded: Vec<_> = request
            .existing_tags
            .iter()
            .map(|tag| casefold(tag))
            .collect();
        excluded.sort_unstable();
        excluded.dedup();
        let key = CacheKey {
            source_signature,
            digest: hasher.finalize(),
            current_slug: request.current_slug.to_owned(),
            excluded,
            limit: request.limit,
        };
        let generation = {
            let mut cache = self
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(cached) = cache.results.get(&key) {
                return Ok(cached.clone());
            }
            cache.generation
        };
        let tags = recommend(main, fts, token, &request, &key.excluded)?;
        let mut cache = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cache.generation == generation {
            cache.results.put(key, tags.clone());
        }
        Ok(tags)
    }
}

#[derive(Clone, Copy)]
struct QueryTerm<'a> {
    token: &'a str,
    tf: u32,
    df: i64,
    idf: f64,
}

impl QueryTerm<'_> {
    fn weight(&self) -> f64 {
        f64::from(self.tf) * self.idf
    }
}

fn query_stats(
    token: &Connection,
    terms: &[(&str, u32)],
    total_docs: i64,
) -> Result<HashMap<String, (i64, f64)>> {
    let mut stats = HashMap::new();
    let mut idfs = HashMap::new();
    for chunk in terms.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        let mut query = token.prepare_cached(&format!(
            "SELECT token, df FROM language_token_stats WHERE token IN ({})",
            placeholders(chunk.len())
        ))?;
        let mut rows = query.query(params_from_iter(chunk.iter().map(|&(term, _)| term)))?;
        while let Some(row) = rows.next()? {
            let term: String = row.get(0)?;
            let df: i64 = row.get(1)?;
            let idf = *idfs
                .entry(df)
                .or_insert_with(|| compute_tag_recommendation_idf(total_docs, df));
            stats.insert(term, (df, idf));
        }
    }
    Ok(stats)
}

fn fts_candidates(fts: &Connection, terms: &[QueryTerm<'_>]) -> Result<BTreeSet<i64>> {
    let matches = terms
        .iter()
        .map(|term| format!("\"{}\"", term.token.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" OR ");
    let result = (|| {
        let mut query = fts.prepare_cached(
            "SELECT rowid FROM docs_fts WHERE docs_fts MATCH ?1
             ORDER BY bm25(docs_fts) LIMIT ?2",
        )?;
        query
            .query_map(params![matches, FTS_CANDIDATE_LIMIT], |row| row.get(0))?
            .collect()
    })();
    match result {
        Err(Error::SqliteFailure(failure, _))
            if matches!(
                failure.code,
                ErrorCode::Unknown
                    | ErrorCode::PermissionDenied
                    | ErrorCode::OperationAborted
                    | ErrorCode::DatabaseBusy
                    | ErrorCode::DatabaseLocked
                    | ErrorCode::ReadOnly
                    | ErrorCode::OperationInterrupted
                    | ErrorCode::SystemIoFailure
                    | ErrorCode::DiskFull
                    | ErrorCode::CannotOpen
                    | ErrorCode::FileLockingProtocolFailed
                    | ErrorCode::SchemaChanged
            ) =>
        {
            // Operational failures leave token-index selection and small-wiki
            // fallback available, as in the reference recommendation path.
            Ok(BTreeSet::new())
        }
        other => other,
    }
}

fn token_candidates(token: &Connection, terms: &[QueryTerm<'_>]) -> Result<BTreeSet<i64>> {
    if terms.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut arguments = Vec::with_capacity(2 * terms.len() + 1);
    for term in terms {
        arguments.push(Value::Text(term.token.to_owned()));
        arguments.push(Value::Real(term.idf));
    }
    arguments.push(Value::Integer(TOKEN_DB_CANDIDATE_LIMIT));
    let values = vec!["(?, ?)"; terms.len()].join(",");
    let mut query = token.prepare_cached(&format!(
        "WITH query_terms(token, idf) AS (VALUES {values})
         SELECT l.doc_id, SUM(l.tf * q.idf) AS token_score, COUNT(DISTINCT l.token) AS overlap_count
         FROM language_doc_tokens l
         JOIN query_terms q ON q.token = l.token
         GROUP BY l.doc_id
         ORDER BY token_score DESC, overlap_count DESC, l.doc_id ASC LIMIT ?",
    ))?;
    query
        .query_map(params_from_iter(arguments), |row| row.get(0))?
        .collect()
}

fn fetch_candidate_docs(
    main: &Connection,
    candidates: &BTreeSet<i64>,
    fallback: bool,
    current_slug: &str,
) -> Result<Vec<i64>> {
    if fallback {
        let mut query =
            main.prepare_cached("SELECT id FROM docs WHERE (?1 = '' OR slug != ?1) ORDER BY id")?;
        return query.query_map([current_slug], |row| row.get(0))?.collect();
    }
    let candidates: Vec<_> = candidates.iter().copied().collect();
    let mut docs = Vec::with_capacity(candidates.len());
    for chunk in candidates.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        let mut query = main.prepare_cached(&format!(
            "SELECT id FROM docs WHERE (? = '' OR slug != ?) AND id IN ({}) ORDER BY id",
            placeholders(chunk.len())
        ))?;
        let args = [
            Value::Text(current_slug.to_owned()),
            Value::Text(current_slug.to_owned()),
        ]
        .into_iter()
        .chain(chunk.iter().copied().map(Value::Integer));
        for row in query.query_map(params_from_iter(args), |row| row.get(0))? {
            docs.push(row?);
        }
    }
    Ok(docs)
}

fn score_with_persisted_idf(
    token: &Connection,
    doc_ids: &[i64],
    terms: &[QueryTerm<'_>],
    query_norm: f64,
    limit: usize,
) -> Result<Vec<(i64, f64)>> {
    let mut query_terms = terms.to_vec();
    query_terms.sort_unstable_by(|left, right| {
        right
            .weight()
            .total_cmp(&left.weight())
            .then_with(|| left.token.cmp(right.token))
    });
    let arguments: Vec<_> = query_terms
        .iter()
        .flat_map(|term| {
            [
                Value::Text(term.token.to_owned()),
                Value::Real(term.weight()),
            ]
        })
        .collect();
    let values = vec!["(?, ?)"; terms.len()].join(",");
    let mut scores = Vec::new();
    for chunk in doc_ids.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        let mut query = token.prepare_cached(&format!(
            "WITH query_terms(token, weight) AS (VALUES {values})
             SELECT l.doc_id, SUM(l.tf * s.idf * q.weight) AS dot, n.norm AS doc_norm
             FROM language_doc_tokens l
             JOIN query_terms q ON q.token = l.token
             JOIN language_token_stats s ON s.token = l.token
             JOIN language_doc_norms n ON n.doc_id = l.doc_id
             WHERE l.doc_id IN ({})
             GROUP BY l.doc_id, n.norm
             HAVING dot > 0 AND n.norm > 0
             ORDER BY (dot / n.norm) DESC, l.doc_id ASC LIMIT ?",
            placeholders(chunk.len())
        ))?;
        let args = arguments
            .iter()
            .cloned()
            .chain(chunk.iter().copied().map(Value::Integer))
            .chain(std::iter::once(Value::Integer(limit as i64)));
        let mut rows = query.query(params_from_iter(args))?;
        while let Some(row) = rows.next()? {
            let dot: f64 = row.get(1)?;
            let doc_norm: f64 = row.get(2)?;
            if dot > 0.0 && doc_norm > 0.0 {
                scores.push((row.get(0)?, dot / (query_norm * doc_norm)));
            }
        }
    }
    // Preserve the original chunk and SQL tie order when floating-point
    // division yields identical final scores.
    scores.sort_by(|left, right| right.1.total_cmp(&left.1));
    scores.truncate(limit);
    Ok(scores)
}

fn score_with_current_idf(
    token: &Connection,
    doc_ids: &[i64],
    terms: &[QueryTerm<'_>],
    query_norm: f64,
    total_docs: i64,
    limit: usize,
) -> Result<Vec<(i64, f64)>> {
    let weights: HashMap<_, _> = terms
        .iter()
        .map(|term| (term.token, term.weight()))
        .collect();
    let mut idfs = HashMap::new();
    let mut scores = Vec::new();
    for chunk in doc_ids.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        let mut query = token.prepare_cached(&format!(
            "SELECT l.doc_id, l.token, SUM(l.tf) AS tf, s.df
             FROM language_doc_tokens l JOIN language_token_stats s ON s.token = l.token
             WHERE l.doc_id IN ({})
             GROUP BY l.doc_id, l.token, s.df
             ORDER BY l.doc_id, l.token",
            placeholders(chunk.len())
        ))?;
        let mut rows = query.query(params_from_iter(chunk))?;
        let mut current_doc = None;
        let mut dot = 0.0;
        let mut norm_squared = 0.0;
        let store = |scores: &mut Vec<_>, id, dot, norm_squared: f64| {
            if let Some(id) = id
                && dot > 0.0
                && norm_squared > 0.0
            {
                scores.push((id, dot / (query_norm * norm_squared.sqrt())));
            }
        };
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            if current_doc != Some(id) {
                store(&mut scores, current_doc, dot, norm_squared);
                current_doc = Some(id);
                dot = 0.0;
                norm_squared = 0.0;
            }
            let tf: i64 = row.get(2)?;
            if tf <= 0 {
                continue;
            }
            let df: i64 = row.get(3)?;
            let idf = *idfs
                .entry(df)
                .or_insert_with(|| compute_tag_recommendation_idf(total_docs, df));
            let weight = tf as f64 * idf;
            norm_squared += weight * weight;
            let word = row.get_ref(1)?.as_str().map_err(|error| {
                Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(error))
            })?;
            if let Some(query_weight) = weights.get(word) {
                dot += weight * query_weight;
            }
        }
        store(&mut scores, current_doc, dot, norm_squared);
    }
    scores.sort_unstable_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    scores.truncate(limit);
    Ok(scores)
}

fn doc_tag_map(main: &Connection, scores: &[(i64, f64)]) -> Result<HashMap<i64, Vec<String>>> {
    let mut tags: HashMap<i64, Vec<String>> = HashMap::new();
    for chunk in scores.chunks(SQLITE_IN_CLAUSE_CHUNK_SIZE) {
        let mut query = main.prepare_cached(&format!(
            "SELECT dt.doc_id, t.name FROM doc_tags dt JOIN tags t ON t.id = dt.tag_id
             WHERE dt.doc_id IN ({}) ORDER BY dt.doc_id, t.name COLLATE NOCASE",
            placeholders(chunk.len())
        ))?;
        let mut rows = query.query(params_from_iter(chunk.iter().map(|&(id, _)| id)))?;
        while let Some(row) = rows.next()? {
            tags.entry(row.get(0)?).or_default().push(row.get(1)?);
        }
    }
    Ok(tags)
}

fn aggregate_tags(
    scores: &[(i64, f64)],
    tags: &HashMap<i64, Vec<String>>,
    excluded: &[String],
    limit: usize,
) -> Vec<String> {
    let similar = scores
        .iter()
        .filter_map(|&(id, similarity)| Some((similarity, tags.get(&id)?)))
        .take(SIMILAR_DOC_LIMIT);
    let mut aggregated: HashMap<String, (&str, usize, f64)> = HashMap::new();
    for (rank, (similarity, names)) in similar.enumerate() {
        let score = similarity * ((SIMILAR_DOC_LIMIT - rank) as f64).powf(RANK_WEIGHT_EXPONENT);
        let mut seen = HashSet::new();
        for name in names {
            let key = casefold(name);
            if excluded.binary_search(&key).is_err() && seen.insert(key.clone()) {
                let entry = aggregated.entry(key).or_insert((name, 0, 0.0));
                entry.1 += 1;
                entry.2 += score;
            }
        }
    }
    let mut ordered: Vec<_> = aggregated.into_iter().collect();
    ordered.sort_unstable_by(|left, right| {
        right
            .1
            .2
            .total_cmp(&left.1.2)
            .then_with(|| right.1.1.cmp(&left.1.1))
            .then_with(|| left.0.cmp(&right.0))
    });
    ordered
        .into_iter()
        .take(limit)
        .map(|(_, (name, _, _))| name.to_owned())
        .collect()
}

fn recommend(
    main: &Connection,
    fts: &Connection,
    token: &Connection,
    request: &RecommendationRequest<'_>,
    excluded: &[String],
) -> Result<Vec<String>> {
    let counters = compute_doc_token_counters(request.title, request.content);
    let mut combined = counters.title;
    for (term, tf) in counters.content {
        *combined.entry(term).or_default() += tf;
    }
    if combined.is_empty() {
        return Ok(Vec::new());
    }
    let total_docs = main_doc_count(main)?;
    if total_docs <= 0 {
        return Ok(Vec::new());
    }

    let raw = ranked_items(&combined, usize::MAX);
    let stats = query_stats(token, &raw, total_docs)?;
    let mut terms: Vec<_> = raw
        .into_iter()
        .filter_map(|(word, tf)| {
            let &(df, idf) = stats.get(word)?;
            (idf > 0.0).then_some(QueryTerm {
                token: word,
                tf,
                df,
                idf,
            })
        })
        .collect();
    terms.sort_unstable_by(|left, right| {
        right
            .weight()
            .total_cmp(&left.weight())
            .then_with(|| right.idf.total_cmp(&left.idf))
            .then_with(|| right.tf.cmp(&left.tf))
            .then_with(|| left.token.cmp(right.token))
    });
    terms.truncate(QUERY_VECTOR_MAX_TOKENS);
    let query_norm = terms
        .iter()
        .map(|term| term.weight() * term.weight())
        .sum::<f64>()
        .sqrt();
    if query_norm == 0.0 {
        return Ok(Vec::new());
    }

    let mut fts_terms: Vec<_> = terms.iter().copied().filter(|term| term.df > 0).collect();
    // The unsquared BM25 query IDF decreases strictly with DF. Stable order
    // preserves the weighted query-term position for otherwise equal terms.
    fts_terms.sort_by_key(|term| (term.df, Reverse(term.tf)));
    fts_terms.truncate(FTS_MAX_QUERY_TERMS);
    let fts_ids = fts_candidates(fts, &fts_terms)?;

    let mut token_terms: Vec<_> = terms
        .iter()
        .copied()
        .filter(|term| {
            term.df > 0 && (term.df as f64) / (total_docs as f64) <= TOKEN_DB_MAX_DF_RATIO
        })
        .collect();
    token_terms.sort_by(|left, right| {
        right
            .idf
            .total_cmp(&left.idf)
            .then_with(|| right.tf.cmp(&left.tf))
    });
    token_terms.truncate(TOKEN_DB_MAX_QUERY_TERMS);
    let token_ids = token_candidates(token, &token_terms)?;
    let candidates = fts_ids.union(&token_ids).copied().collect::<BTreeSet<_>>();
    let fallback_requested = candidates.len() < MIN_CANDIDATE_FALLBACK;
    let fallback = fallback_requested && total_docs <= FULL_SCAN_MAX_DOCS;
    let doc_ids = fetch_candidate_docs(main, &candidates, fallback, request.current_slug)?;
    let limit = (SIMILAR_DOC_LIMIT * 10)
        .max(request.limit.saturating_mul(10))
        .min(SCORE_DOC_LIMIT)
        .min(doc_ids.len());
    let scores = if limit == 0 {
        Vec::new()
    } else if idf_is_current(token, total_docs)? {
        score_with_persisted_idf(token, &doc_ids, &terms, query_norm, limit)?
    } else {
        score_with_current_idf(token, &doc_ids, &terms, query_norm, total_docs, limit)?
    };
    let tags = doc_tag_map(main, &scores)?;
    let result = aggregate_tags(&scores, &tags, excluded, request.limit);

    static DEBUG: LazyLock<bool> =
        LazyLock::new(|| std::env::var("PERSONALWIKI_TAG_RECOMMEND_DEBUG").as_deref() == Ok("1"));
    if *DEBUG {
        let query_tokens: u32 = combined.values().sum();
        let tagged_docs = scores
            .iter()
            .filter(|(id, _)| tags.contains_key(id))
            .count();
        println!(
            "[TAG_RECOMMEND] query_tokens={query_tokens} query_vector_terms={} selected_fts_terms={} selected_token_db_terms={} fts_candidates={} token_db_candidates={} merged_candidates={} fallback_used={fallback} fallback_skipped={} scored_docs={tagged_docs} final_tags={}",
            terms.len(),
            fts_terms.len(),
            token_terms.len(),
            fts_ids.len(),
            token_ids.len(),
            candidates.len(),
            fallback_requested && !fallback,
            result.len()
        );
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rebuild_language_token_index;

    #[test]
    fn cosine_scores_match_python_with_persisted_and_current_idf() -> Result<()> {
        let main = Connection::open_in_memory()?;
        let fts = Connection::open_in_memory()?;
        let token = Connection::open_in_memory()?;
        main.execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, slug TEXT, updated_at TEXT);
             INSERT INTO docs VALUES (1,'alpha','1',''), (2,'beta','2',''), (3,'gamma','3','');",
        )?;
        fts.execute_batch(
            "CREATE VIRTUAL TABLE docs_fts USING fts5(title, content);
             INSERT INTO docs_fts (rowid, title, content) VALUES
                (1, 'alpha', 'beta beta gamma'),
                (2, 'beta', 'alpha delta delta'),
                (3, 'gamma', 'gamma');",
        )?;
        rebuild_language_token_index(&token, &main, &fts)?;

        let query = |total_docs| {
            [("alpha", 1, 2), ("beta", 2, 2), ("delta", 1, 1)].map(|(token, tf, df)| QueryTerm {
                token,
                tf,
                df,
                idf: compute_tag_recommendation_idf(total_docs, df),
            })
        };
        let norm = |terms: &[QueryTerm<'_>]| {
            terms
                .iter()
                .map(|term| term.weight().powi(2))
                .sum::<f64>()
                .sqrt()
        };
        let persisted_terms = query(3);
        let persisted = score_with_persisted_idf(
            &token,
            &[1, 2, 3],
            &persisted_terms,
            norm(&persisted_terms),
            3,
        )?;
        let current_terms = query(4);
        let current = score_with_current_idf(
            &token,
            &[1, 2, 3],
            &current_terms,
            norm(&current_terms),
            4,
            3,
        )?;
        // Python's two scorers were run with the same persisted rows and
        // query "alpha beta" / "beta delta", at corpus sizes three and four.
        let python = [
            [(2, 0.8502640847218419), (1, 0.7221788056006824)],
            [(2, 0.8445193841204233), (1, 0.7410143742228382)],
        ];
        for (actual, expected) in [persisted, current].into_iter().zip(python) {
            assert_eq!(actual.len(), expected.len());
            for ((id, score), (expected_id, expected_score)) in actual.into_iter().zip(expected) {
                assert_eq!(id, expected_id);
                assert!((score - expected_score).abs() <= 1e-12);
            }
        }
        Ok(())
    }
}
