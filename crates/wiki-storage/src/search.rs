use std::collections::HashMap;
use std::sync::LazyLock;

use anyhow::Result;
use regex::Regex;
use rusqlite::{params, params_from_iter, types::Value};

use crate::files::{py_trim, py_whitespace};
use crate::{
    DocumentSummary, IN_CHUNK_SIZE, SearchHit, WikiDb, casefold, parse_tags, query_all, slots,
    summary_row,
};

const INVALID_QUERY: &str = "검색식이 올바르지 않습니다. 예: flask AND sqlite, python NOT django";
const START_MARK: &str = "\u{fdd0}PersonalWikiHighlight\u{fdd1}";
const END_MARK: &str = "\u{fdd0}PersonalWikiHighlightEnd\u{fdd1}";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operator {
    And,
    Or,
    Not,
}

impl WikiDb {
    pub fn search(&self, query: &str, limit: i64) -> Result<(Vec<SearchHit>, Option<String>)> {
        let query = py_trim(query);
        if query.is_empty() {
            return Ok((Vec::new(), None));
        }
        let limit = limit.clamp(1, 1_000);
        let fts_rows = query_all(
            &self.fts,
            "SELECT rowid, snippet(docs_fts, 1, ?, ?, ' ... ', 24) FROM docs_fts
             WHERE docs_fts MATCH ? ORDER BY bm25(docs_fts) LIMIT ?",
            params![START_MARK, END_MARK, normalize_search_query(query), limit],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<String>>(1)?.unwrap_or_default(),
                ))
            },
        );
        let (fts_rows, error) = match fts_rows {
            Ok(rows) => (rows, None),
            Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::Unknown) => {
                (Vec::new(), Some(INVALID_QUERY.to_owned()))
            }
            Err(error) => return Err(error.into()),
        };

        let ids: Vec<_> = fts_rows.iter().map(|(id, _)| *id).collect();
        let mut documents = self.summaries_by_id(&ids)?;
        let mut all_tags = self.document_tags_by_id(&ids)?;
        let mut positions = HashMap::new();
        let mut hits = Vec::with_capacity(fts_rows.len());
        for (id, excerpt) in fts_rows {
            if let Some(mut doc) = documents.remove(&id) {
                positions.insert(id, hits.len());
                doc.tags = all_tags.remove(&id).unwrap_or_default();
                hits.push(search_hit(doc, excerpt, Vec::new()));
            }
        }

        let tag_hits = self.search_tags(query, limit)?;
        let tag_ids: Vec<_> = tag_hits
            .iter()
            .map(|(doc, _)| doc.id)
            .filter(|id| !positions.contains_key(id))
            .collect();
        let mut tag_map = self.document_tags_by_id(&tag_ids)?;
        for (mut doc, matched_tags) in tag_hits {
            if let Some(&position) = positions.get(&doc.id) {
                hits[position].matched_tags = matched_tags;
            } else {
                doc.tags = tag_map.remove(&doc.id).unwrap_or_default();
                hits.push(search_hit(doc, String::new(), matched_tags));
            }
        }
        Ok((hits, error))
    }

    fn summaries_by_id(&self, ids: &[i64]) -> Result<HashMap<i64, DocumentSummary>> {
        let mut documents = HashMap::with_capacity(ids.len());
        for chunk in ids.chunks(IN_CHUNK_SIZE) {
            let slots = slots(chunk.len());
            let rows = query_all(
                &self.main,
                &format!(
                    "SELECT id, title, slug, created_at, updated_at FROM docs WHERE id IN ({slots})"
                ),
                params_from_iter(chunk),
                summary_row,
            )?;
            documents.extend(rows.into_iter().map(|doc| (doc.id, doc)));
        }
        Ok(documents)
    }

    fn search_tags(&self, query: &str, limit: i64) -> Result<Vec<(DocumentSummary, Vec<String>)>> {
        let expression = parse_tag_expression(query);
        if expression.is_empty() {
            return Ok(Vec::new());
        }
        let mut predicates = String::new();
        let mut positive = Vec::new();
        let mut all = Vec::new();
        const EXISTS: &str = "EXISTS (
             SELECT 1 FROM doc_tags filter_dt JOIN tags filter_t ON filter_t.id = filter_dt.tag_id
             WHERE filter_dt.doc_id = d.id AND filter_t.name LIKE ? ESCAPE '\\' COLLATE NOCASE)";
        for (operator, term) in expression {
            let pattern = format!(
                "%{}%",
                term.replace('\\', "\\\\")
                    .replace('%', "\\%")
                    .replace('_', "\\_")
            );
            predicates = match (predicates.is_empty(), operator) {
                (true, Operator::Not) => format!("NOT {EXISTS}"),
                (true, _) => EXISTS.to_owned(),
                (false, Operator::And) => format!("({predicates}) AND {EXISTS}"),
                (false, Operator::Or) => format!("({predicates}) OR {EXISTS}"),
                (false, Operator::Not) => format!("({predicates}) AND NOT {EXISTS}"),
            };
            if operator != Operator::Not {
                positive.push(Value::Text(pattern.clone()));
            }
            all.push(Value::Text(pattern));
        }
        let matched_tags_sql = if positive.is_empty() {
            "''".to_owned()
        } else {
            let matched = std::iter::repeat_n(
                "matched_t.name LIKE ? ESCAPE '\\' COLLATE NOCASE",
                positive.len(),
            )
            .collect::<Vec<_>>()
            .join(" OR ");
            format!(
                "(SELECT GROUP_CONCAT(DISTINCT matched_t.name)
                FROM doc_tags matched_dt JOIN tags matched_t ON matched_t.id = matched_dt.tag_id
                WHERE matched_dt.doc_id = d.id AND ({matched}))"
            )
        };
        positive.extend(all);
        positive.push(Value::Integer(limit));
        Ok(query_all(
            &self.main,
            &format!("SELECT d.id, d.title, d.slug, d.created_at, d.updated_at, {matched_tags_sql}
                 FROM docs d WHERE {predicates} ORDER BY d.updated_at DESC, d.title COLLATE NOCASE LIMIT ?"),
            params_from_iter(positive),
            |row| {
                let tags = row.get::<_, Option<String>>(5)?.unwrap_or_default();
                Ok((summary_row(row)?, parse_tags(&tags)))
            },
        )?)
    }
}

fn search_hit(doc: DocumentSummary, excerpt: String, matched_tags: Vec<String>) -> SearchHit {
    let excerpt_html = excerpt.contains(['<', '>', '&', '"', '\'']).then(|| {
        let mut escaped = String::with_capacity(excerpt.len());
        for ch in excerpt.chars() {
            match ch {
                '<' => escaped.push_str("&lt;"),
                '>' => escaped.push_str("&gt;"),
                '&' => escaped.push_str("&amp;"),
                '"' => escaped.push_str("&#34;"),
                '\'' => escaped.push_str("&#39;"),
                _ => escaped.push(ch),
            }
        }
        render_highlights(escaped)
    });
    SearchHit {
        title: doc.title,
        slug: doc.slug,
        created_at: doc.created_at,
        updated_at: doc.updated_at,
        tags: doc.tags,
        excerpt: render_highlights(excerpt),
        matched_tags,
        excerpt_html,
    }
}

fn render_highlights(excerpt: String) -> String {
    if excerpt.contains(START_MARK) {
        excerpt
            .replace(START_MARK, "<mark>")
            .replace(END_MARK, "</mark>")
    } else if excerpt.contains(END_MARK) {
        excerpt.replace(END_MARK, "</mark>")
    } else {
        excerpt
    }
}

fn normalize_search_query(query: &str) -> String {
    static BOOLEAN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)and|or|not").unwrap());
    static WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[\p{L}\p{N}_]").unwrap());
    let contains_word_char =
        |value: Option<char>| value.is_some_and(|ch| WORD.is_match(ch.encode_utf8(&mut [0; 4])));
    let swapped = BOOLEAN.replace_all(query, |captures: &regex::Captures<'_>| {
        let m = captures.get(0).unwrap();
        if contains_word_char(query[..m.start()].chars().next_back())
            || contains_word_char(query[m.end()..].chars().next())
        {
            m.as_str().to_owned()
        } else {
            m.as_str().to_ascii_uppercase()
        }
    });
    swapped
        .split(py_whitespace)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn parse_tag_expression(query: &str) -> Vec<(Operator, &str)> {
    static TAG_TERMS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#""[^"]*"|\(|\)|[^\s\u{001c}-\u{001f}()]+"#).unwrap());
    let mut expression = Vec::new();
    let mut pending = Operator::Or;
    for raw in TAG_TERMS.find_iter(query).map(|m| m.as_str()) {
        if matches!(raw, "(" | ")") {
            continue;
        }
        let term = py_trim(raw)
            .trim_matches(['"', '\''])
            .trim_start_matches('#');
        if term.is_empty() {
            continue;
        }
        pending = match casefold(term).as_str() {
            "and" => Operator::And,
            "or" => Operator::Or,
            "not" => Operator::Not,
            _ => {
                if expression.len() == 20 {
                    break;
                }
                expression.push((pending, term));
                Operator::Or
            }
        };
    }
    expression
}
