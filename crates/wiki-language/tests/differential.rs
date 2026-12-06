use rusqlite::{Connection, Result, params};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::HashMap,
    hint::black_box,
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};
use wiki_language::{
    RecommendationCache, RecommendationRequest, apply_korean_spell_autofix,
    choose_content_token_limit, collect_korean_spell_issues, compute_doc_token_counters,
    count_bounded_text_tokens, delete_language_doc_tokens, ensure_language_token_index_current,
    ensure_language_token_tables, finalize_language_token_batch,
    language_token_index_needs_rebuild, rebuild_language_token_index, tokenize_text,
    upsert_language_doc_tokens,
};

type Document = (i64, String, String, String);
type Request = (String, String, String, Vec<String>, usize);
type Counter = HashMap<String, u32>;

#[derive(Deserialize)]
struct Corpus {
    docs: Vec<Document>,
    stats: Vec<(String, i64, f64)>,
    tokens: Vec<(i64, String, u32, String)>,
    norms: Vec<(i64, f64, i64)>,
    current: Vec<Vec<String>>,
    stale: Vec<Vec<String>>,
}

#[derive(Deserialize)]
struct Oracle {
    token_cases: Vec<(String, usize, usize, Vec<String>, Counter)>,
    term_limits: Vec<(usize, HashMap<String, Counter>, usize)>,
    spell: (String, String, Value, (String, String)),
    requests: Vec<Request>,
    corpora: Vec<Corpus>,
}

const REQUESTS: &[(&str, &str, &str, &[&str], usize)] = &[
    (
        "전문가이고",
        "처리하면 SQLite 시스템 데이터",
        "doc-7",
        &[],
        25,
    ),
    (
        "Distributed",
        "transactions WAL durability",
        "",
        &["ARCHITECTURE"],
        3,
    ),
    ("旅日記", "東京 여행 일정", "", &["strasse"], 12),
    ("", "purple01 purple03 purple07 words00004", "", &[], 10),
    ("", "unknownwordonly", "", &[], 25),
    ("", "", "", &[], 25),
];

fn python_oracle(mode: &str) -> Value {
    let python = std::env::var_os("PERSONALWIKI_PYTHON_REFERENCE")
        .expect("set PERSONALWIKI_PYTHON_REFERENCE to the Python reference interpreter");
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = crate_dir.parent().unwrap().parent().unwrap();
    let reference = std::env::var_os("PERSONALWIKI_PYTHON_REFERENCE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let retained = root.join("tests/reference");
            if retained.join("language_tools.py").is_file() {
                retained
            } else {
                root.to_owned()
            }
        });
    let result = Command::new(python)
        .arg(crate_dir.join("tests/oracle.py"))
        .arg(reference)
        .arg(mode)
        .output()
        .expect("start the Python reference");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    serde_json::from_slice(&result.stdout).unwrap()
}

fn create_databases(documents: &[Document]) -> Result<(Connection, Connection, Connection)> {
    let main = Connection::open_in_memory()?;
    let fts = Connection::open_in_memory()?;
    let token = Connection::open_in_memory()?;
    main.execute_batch(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, slug TEXT, updated_at TEXT);
         CREATE TABLE tags (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE UNIQUE);
         CREATE TABLE doc_tags (doc_id INTEGER, tag_id INTEGER, PRIMARY KEY(doc_id, tag_id));
         CREATE TABLE wiki_meta (key TEXT PRIMARY KEY, value TEXT);
         INSERT INTO wiki_meta VALUES ('corpus_revision', '13');",
    )?;
    fts.execute(
        "CREATE VIRTUAL TABLE docs_fts USING fts5(title, content)",
        [],
    )?;
    main.execute_batch("BEGIN")?;
    fts.execute_batch("BEGIN")?;
    for (id, title, content, tag) in documents {
        main.execute(
            "INSERT INTO docs VALUES (?1, ?2, ?3, ?4)",
            params![id, title, format!("doc-{id}"), "2026-12-06"],
        )?;
        main.execute("INSERT OR IGNORE INTO tags (name) VALUES (?1)", [tag])?;
        main.execute(
            "INSERT INTO doc_tags SELECT ?1, id FROM tags WHERE name = ?2 UNION SELECT ?1,-1",
            params![id, tag],
        )?;
        fts.execute(
            "INSERT INTO docs_fts (rowid, title, content) VALUES (?1, ?2, ?3)",
            params![id, title, content],
        )?;
    }
    main.execute_batch("COMMIT")?;
    fts.execute_batch("COMMIT")?;
    Ok((main, fts, token))
}

fn recommendations(
    main: &Connection,
    fts: &Connection,
    token: &Connection,
    cache: &RecommendationCache,
    requests: &[Request],
) -> Vec<Vec<String>> {
    requests
        .iter()
        .map(|(title, content, current_slug, existing_tags, limit)| {
            cache
                .recommend_tags(
                    main,
                    fts,
                    token,
                    RecommendationRequest {
                        title,
                        content,
                        current_slug,
                        existing_tags,
                        limit: *limit,
                    },
                )
                .unwrap()
        })
        .collect()
}

#[test]
fn shared_stems_and_versioned_indexes() {
    assert_eq!(
        tokenize_text("문서에서 기능을 사용합니다 전문가 김민수"),
        ["전문", "김민수"]
    );
    assert_eq!(tokenize_text("전문가이고 전문가이면"), ["전문", "전문"]);
    assert_eq!(tokenize_text("the Flask API"), ["flask", "api"]);
    assert!(tokenize_text("내가").is_empty());
    assert_eq!(tokenize_text("![[전문가.png]] 전문가"), ["전문"]);
    assert_eq!(
        tokenize_text("![[ignore]] 한글 aßDRILLS 東京 KELVIN 100 12345"),
        ["drill", "kelvin", "12345", "한글"]
    );
    assert_eq!(
        wiki_language::strip_korean_ending_stopwords("전문가에게서는"),
        "전문"
    );
    assert_eq!(
        wiki_language::strip_korean_ending_stopwords("을바람"),
        "을바람"
    );
    assert_eq!(
        wiki_language::remove_korean_stopwords_aggressively("문서화"),
        "화"
    );
    assert_eq!(
        wiki_language::strip_korean_ending_stopwords(&format!(
            "{}{}",
            "전".repeat(129),
            "가".repeat(24)
        )),
        format!("{}{}", "전".repeat(129), "가".repeat(8))
    );
    assert!(tokenize_text(&format!("{} {}", "a".repeat(257), "전".repeat(257))).is_empty());

    let (main, fts, token) = create_databases(&[
        (
            1,
            "전문가".into(),
            "전문가가 설계한다".into(),
            "expert-topic".into(),
        ),
        (
            2,
            "Cooking".into(),
            "bread oven recipe".into(),
            "cooking".into(),
        ),
        (
            3,
            "Music".into(),
            "piano melody rhythm".into(),
            "music".into(),
        ),
    ])
    .unwrap();
    ensure_language_token_tables(&token).unwrap();
    let legacy_version = "tag-token-v6-korean-suffix-stopwords-bounded";
    token.execute("INSERT INTO language_index_meta(key, value) VALUES ('tokenizer_version', ?1), ('total_docs', '3'), ('source_signature', 'corpus-v1|13')", [legacy_version]).unwrap();
    upsert_language_doc_tokens(&token, &main, 1, "전문가", "전문가가 설계한다", false).unwrap();
    assert!(language_token_index_needs_rebuild(&token, &main).unwrap());
    let (rebuilt, docs, _) = ensure_language_token_index_current(&token, &main, &fts).unwrap();
    assert!(rebuilt);
    assert_eq!(docs, 3);
    assert!(!language_token_index_needs_rebuild(&token, &main).unwrap());
    let mut list = token
        .prepare("SELECT name FROM pragma_index_list('language_doc_tokens') ORDER BY name")
        .unwrap();
    let names: Vec<String> = list
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_>>()
        .unwrap();
    assert_eq!(
        names,
        [
            "idx_language_doc_tokens_token_doc_tf",
            "sqlite_autoindex_language_doc_tokens_1"
        ]
    );
    assert_eq!(
        recommendations(
            &main,
            &fts,
            &token,
            &RecommendationCache::default(),
            &[("전문가이고".into(), "".into(), "".into(), vec![], 3)]
        ),
        [["expert-topic"]]
    );
}

#[test]
fn failed_update_rolls_back_token_rows_and_df() {
    let (main, fts, token) =
        create_databases(&[(1, "Original".into(), "content".into(), "tag".into())]).unwrap();
    rebuild_language_token_index(&token, &main, &fts).unwrap();
    token
        .execute_batch(
            "CREATE TRIGGER fault BEFORE INSERT ON language_doc_tokens
         WHEN NEW.token = 'problem' BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        )
        .unwrap();
    assert!(upsert_language_doc_tokens(&token, &main, 1, "Problem", "after", true).is_err());
    let mut query = token
        .prepare("SELECT token FROM language_token_stats ORDER BY token")
        .unwrap();
    let tokens: Vec<String> = query
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_>>()
        .unwrap();
    assert_eq!(tokens, ["content", "original"]);
    let before: i64 = token
        .query_row(
            "SELECT COUNT(*) FROM language_doc_tokens WHERE doc_id=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(before, 2);
}

#[test]
fn doc_count_returning_to_previous_value_keeps_idf_stale() {
    let (main, fts, token) = create_databases(&[
        (1, "Original".into(), "content".into(), "tag".into()),
        (2, "Document".into(), "payload".into(), "topic".into()),
    ])
    .unwrap();
    rebuild_language_token_index(&token, &main, &fts).unwrap();
    let idf_generation = || {
        token
            .query_row(
                "SELECT value FROM language_index_meta WHERE key='idf_total_docs'",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
    };
    assert_eq!(idf_generation(), "2");

    main.execute(
        "INSERT INTO docs VALUES (3, 'Replacement', 'replacement', '2026-12-06')",
        [],
    )
    .unwrap();
    main.execute("UPDATE wiki_meta SET value = '14'", [])
        .unwrap();
    upsert_language_doc_tokens(&token, &main, 3, "Replacement", "format", true).unwrap();
    main.execute("DELETE FROM docs WHERE id = 1", []).unwrap();
    main.execute("UPDATE wiki_meta SET value = '15'", [])
        .unwrap();
    delete_language_doc_tokens(&token, &main, 1, true).unwrap();
    assert_eq!(idf_generation(), "");

    finalize_language_token_batch(&token, &main).unwrap();
    assert_eq!(idf_generation(), "2");
    let idf: f64 = token
        .query_row(
            "SELECT idf FROM language_token_stats WHERE token='replacement'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!((idf - wiki_language::compute_tag_recommendation_idf(2, 1)).abs() <= 1e-12);
}

#[test]
fn bounded_rebuild_keeps_long_document_tokens_attached_to_their_ids() {
    let documents = vec![
        (
            1,
            "Distributed".into(),
            "durability 설계에서 서울\n".repeat(2000),
            "first".into(),
        ),
        (
            2,
            "Bread".into(),
            "recipe oven bread yeast\n".repeat(2000),
            "second".into(),
        ),
        (
            3,
            "Garden".into(),
            "tomato bumblebee soil\n".repeat(2000),
            "third".into(),
        ),
    ];
    let (main, fts, token) = create_databases(&documents).unwrap();
    rebuild_language_token_index(&token, &main, &fts).unwrap();
    let mut query = token
        .prepare("SELECT token, tf FROM language_doc_tokens WHERE doc_id = ?1 AND field = ?2")
        .unwrap();
    for (id, title, content, _) in &documents {
        let counters = compute_doc_token_counters(title, content);
        for (field, expected) in [("title", counters.title), ("content", counters.content)] {
            let actual: Counter = query
                .query_map(params![id, field], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<_>>()
                .unwrap();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
#[ignore = "requires the independently installed Python reference interpreter"]
fn matches_python_reference() {
    let oracle: Oracle = serde_json::from_value(python_oracle("verify")).unwrap();
    for (text, chars, max_tokens, tokens, expected) in &oracle.token_cases {
        assert_eq!(tokenize_text(text), *tokens, "{text}");
        assert_eq!(
            count_bounded_text_tokens(text, *chars, *max_tokens),
            *expected,
            "{text}"
        );
    }
    for (repeat, expected, limit) in oracle.term_limits {
        let terms: Vec<_> = (0..1500)
            .chain(0..repeat)
            .map(|n| format!("term{n:05}"))
            .collect();
        let content = terms.join(" ");
        let raw = count_bounded_text_tokens(&content, content.len(), 20000);
        assert_eq!(choose_content_token_limit(&raw), limit);
        let counters = compute_doc_token_counters("도시들 title", &content);
        assert_eq!(counters.title, expected["title"]);
        assert_eq!(counters.content, expected["content"]);
    }
    let (title, content, issues, corrected) = oracle.spell;
    assert_eq!(
        serde_json::to_value(collect_korean_spell_issues(&title, &content)).unwrap(),
        issues
    );
    assert_eq!(apply_korean_spell_autofix(&title, &content), corrected);

    for corpus in oracle.corpora {
        let (main, fts, token) = create_databases(&corpus.docs).unwrap();
        let expected_docs = corpus.docs.len() as i64;
        assert_eq!(
            rebuild_language_token_index(&token, &main, &fts).unwrap(),
            (expected_docs, corpus.stats.len() as i64)
        );
        let mut query = token
            .prepare("SELECT token, df, idf FROM language_token_stats ORDER BY token")
            .unwrap();
        let stats: Vec<(String, i64, f64)> = query
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        for (actual, expected) in stats.iter().zip(&corpus.stats) {
            assert_eq!((&actual.0, actual.1), (&expected.0, expected.1));
            assert!(
                (actual.2 - expected.2).abs() <= 1e-12,
                "term {}: {} {}",
                actual.0,
                actual.2,
                expected.2
            );
        }
        let mut query = token.prepare("SELECT doc_id, token, tf, field FROM language_doc_tokens ORDER BY doc_id, token, field").unwrap();
        let rows: Vec<(i64, String, u32, String)> = query
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(rows, corpus.tokens);
        let mut query = token
            .prepare("SELECT doc_id, norm, token_count FROM language_doc_norms ORDER BY doc_id")
            .unwrap();
        let rows: Vec<(i64, f64, i64)> = query
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(rows.len(), corpus.norms.len());
        for (actual, expected) in rows.iter().zip(&corpus.norms) {
            assert_eq!((actual.0, actual.2), (expected.0, expected.2));
            assert!((actual.1 - expected.1).abs() <= 1e-12);
        }

        let cache = RecommendationCache::default();
        assert_eq!(
            recommendations(&main, &fts, &token, &cache, &oracle.requests),
            corpus.current
        );
        let id = expected_docs + 1;
        main.execute(
            "INSERT INTO docs VALUES (?1, ?2, ?3, '2026-12-06')",
            params![id, "전문가이고", format!("doc-{id}")],
        )
        .unwrap();
        main.execute("UPDATE wiki_meta SET value = '14'", [])
            .unwrap();
        main.execute(
            "INSERT INTO doc_tags SELECT ?1, id FROM tags WHERE name='Travel'",
            [id],
        )
        .unwrap();
        fts.execute(
            "INSERT INTO docs_fts (rowid, title, content) VALUES (?1, ?2, ?3)",
            params![id, "전문가이고", "전문가가 처리합니다 여행"],
        )
        .unwrap();
        upsert_language_doc_tokens(
            &token,
            &main,
            id,
            "전문가이고",
            "전문가가 처리합니다 여행",
            true,
        )
        .unwrap();
        let before = token.total_changes();
        assert_eq!(
            recommendations(&main, &fts, &token, &cache, &oracle.requests),
            corpus.stale
        );
        assert_eq!(
            token.total_changes(),
            before,
            "recommendations must remain read-only"
        );
    }
}

fn corpus(size: i64) -> Vec<Document> {
    let groups = [
        (
            "전문가이고",
            "전문가가 처리합니다 설계에서 분산 시스템 SQLite",
            "Straße",
        ),
        ("旅日記", "東京 여행 일정 itinerary airport train", "Travel"),
        (
            "Distributed",
            "transactions distributed reliable WAL durability",
            "Architecture",
        ),
        (
            "Garden",
            "flower soil vegetables bumblebees garden",
            "Garden",
        ),
        ("Baking", "bran bread yeast oven recipe bakery", "Baking"),
        (
            "데이터",
            "데이터에서 처리하면 저장장치 한국어 token language",
            "STRASSE",
        ),
    ];
    let long_tail: String = (0..400)
        .map(|i| format!("term{i:05}"))
        .collect::<Vec<_>>()
        .join(" ");
    (1..=size)
        .map(|id| {
            let (title, content, tag) = groups[(id as usize - 1) % groups.len()];
            let title = format!("{title} topic{id:05}");
            let mut content = format!("{content} purple{:02} words{id:05}", id % 20);
            if id % 20 == 0 || id == 1 {
                content = format!("{content}\n").repeat(50);
                content.push_str(&long_tail);
            }
            (id, title, content, tag.into())
        })
        .collect()
}

fn timed(samples: usize, mut operation: impl FnMut()) -> Vec<u64> {
    (0..samples)
        .map(|_| {
            let start = Instant::now();
            operation();
            start.elapsed().as_nanos() as u64
        })
        .collect()
}

fn percentiles(mut values: Vec<u64>) -> (f64, f64) {
    values.sort_unstable();
    let ms = |index: usize| values[index] as f64 / 1_000_000.0;
    (
        ms(values.len() / 2),
        ms((values.len() * 95).div_ceil(100) - 1),
    )
}

#[test]
#[ignore = "run with --release and the Python reference interpreter"]
fn compare_language_benchmarks() {
    let python: HashMap<String, HashMap<String, Vec<u64>>> =
        serde_json::from_value(python_oracle("benchmark")).unwrap();
    let requests: Vec<_> = REQUESTS
        .iter()
        .map(|&(title, content, slug, existing_tags, limit)| {
            (
                title.into(),
                content.into(),
                slug.into(),
                existing_tags.iter().map(|&tag| tag.into()).collect(),
                limit,
            )
        })
        .collect();
    println!("| Documents | Operation | Python p50/p95 ms | Rust p50/p95 ms |");
    println!("|---:|---|---:|---:|");
    for size in [100, 1000, 10000] {
        let docs = corpus(size);
        let (main, fts, token) = create_databases(&docs).unwrap();
        let cache = RecommendationCache::default();
        let mixed = &docs[0].2;
        black_box(compute_doc_token_counters("Mixed document", mixed));
        let tokenizer = timed(101, || {
            black_box(compute_doc_token_counters("Mixed document", mixed));
        });
        let rebuild = timed(5, || {
            black_box(rebuild_language_token_index(&token, &main, &fts).unwrap());
        });
        let recommendations = timed(21, || {
            cache.invalidate();
            black_box(recommendations(&main, &fts, &token, &cache, &requests));
        });
        for (name, results) in [
            ("tokenization", tokenizer),
            ("rebuild", rebuild),
            ("recommendation", recommendations),
        ] {
            let (p50, p95) = percentiles(python[&size.to_string()][name].clone());
            let (r50, r95) = percentiles(results);
            println!("| {size} | {name} | {p50:.3}/{p95:.3} | {r50:.3}/{r95:.3} |");
        }
    }
}
