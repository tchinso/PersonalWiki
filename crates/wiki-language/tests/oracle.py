"""Differential oracle and benchmark for the independently runnable backend."""

import json
import sqlite3
import sys
import time

sys.path.insert(0, sys.argv[1])
import language_tools as lt


def connection():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    return conn


def corpus(size, long_docs=False):
    docs = []
    groups = (
        ("전문가이고", "전문가가 처리합니다 설계에서 분산 시스템 SQLite", "Straße"),
        ("旅日記", "東京 여행 일정 itinerary airport train", "Travel"),
        ("Distributed", "transactions distributed reliable WAL durability", "Architecture"),
        ("Garden", "flower soil vegetables bumblebees garden", "Garden"),
        ("Baking", "bran bread yeast oven recipe bakery", "Baking"),
        ("데이터", "데이터에서 처리하면 저장장치 한국어 token language", "STRASSE"),
    )
    for doc_id in range(1, size + 1):
        title, content, tag = groups[(doc_id - 1) % len(groups)]
        title += f" topic{doc_id:05d}"
        content += f" purple{doc_id % 20:02d} words{doc_id:05d}"
        if long_docs and (doc_id % 20 == 0 or doc_id == 1):
            content = (content + "\n") * 50 + " ".join(f"term{n:05d}" for n in range(400))
        docs.append((doc_id, title, content, tag))
    return docs


def databases(documents):
    main, fts, token = connection(), connection(), connection()
    main.executescript("""CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, slug TEXT, updated_at TEXT);
        CREATE TABLE tags (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE UNIQUE);
        CREATE TABLE doc_tags (doc_id INTEGER, tag_id INTEGER, PRIMARY KEY(doc_id, tag_id));
        CREATE TABLE wiki_meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO wiki_meta VALUES ('corpus_revision', '13');""")
    fts.execute("CREATE VIRTUAL TABLE docs_fts USING fts5(title, content)")
    for doc_id, title, content, tag in documents:
        main.execute("INSERT INTO docs VALUES (?, ?, ?, ?)", (doc_id, title, f"doc-{doc_id}", "2026-12-06"))
        main.execute("INSERT OR IGNORE INTO tags (name) VALUES (?)", (tag,))
        main.execute(
            "INSERT INTO doc_tags SELECT ?, id FROM tags WHERE name=? UNION SELECT ?,-1",
            (doc_id, tag, doc_id),
        )
        fts.execute("INSERT INTO docs_fts (rowid, title, content) VALUES (?, ?, ?)", (doc_id, title, content))
    main.commit()
    fts.commit()
    return main, fts, token


REQUESTS = (
    ("전문가이고", "처리하면 SQLite 시스템 데이터", "doc-7", [], 25),
    ("Distributed", "transactions WAL durability", "", ["ARCHITECTURE"], 3),
    ("旅日記", "東京 여행 일정", "", ["strasse"], 12),
    ("", "purple01 purple03 purple07 words00004", "", [], 10),
    ("", "unknownwordonly", "", [], 25),
    ("", "", "", [], 25),
)


def recommendations(main, fts, token):
    lt.invalidate_tag_recommendation_cache()
    return [
        lt.recommend_tags(main, fts, token, title=title, content=content,
                          current_slug=slug, exclude_tags=excluded, limit=limit)
        for title, content, slug, excluded, limit in REQUESTS
    ]


def oracle():
    spelling = ("😀 컨텐츠 그 때 이 때 때문에 그 때문에 이 때 문 " +
                " | ".join(wrong for wrong, replace in lt.KOREAN_SPELL_REPLACE_DB))
    text_samples = [
        ("Korean 전문가이고, 처리하면 문서에서 기능을 사용합니다", 250, 100),
        ("HTTP the cats Cities processes brushes statuses Buses Ba 1222 12345 2B fiLe", 250, 100),
        ("![[ignore this!]] skip ![이미지](https://example/path) keep 日本語 데이터", 250, 100),
        ("![open\nlink](x) ß é KELVIN İTEM ǅǆ abcéDEF fullwidth ＡＢ", 250, 100),
        ("日本語だけ かたかな 한국어 전문 언어를\u0000언어", 100, 2),
        ("😀🙂전문가이고 after other", 6, 10),
        ("안녕했\\![[전문가]]여기에", 500, 0),
        ("a" * 264 + "s " + "전" * 280 + "이고 text", 400, 10),
        ("empty", 0, 10),
        ("![[bad\r\nspan]] unmatched ![alt](nested) tail", 250, 100),
    ]
    cases = [
        (text, chars, max_tokens, lt.tokenize_text(text),
         lt.count_bounded_text_tokens(text, max_chars=chars, max_tokens=max_tokens))
        for text, chars, max_tokens in text_samples
    ]
    term_limits = [
        (n, lt.compute_doc_token_counters("도시들 title", text), lt.choose_content_token_limit(raw))
        for n in [0, 299, 300, 399, 400, 600]
        for text in [" ".join([f"term{i:05d}" for i in range(1500)] + [f"term{i:05d}" for i in range(n)])]
        for raw in [lt.count_bounded_text_tokens(text, max_chars=len(text), max_tokens=20000)]
    ]
    corpora = []
    for size in (30, 1050):
        docs = corpus(size)
        main, fts, token = databases(docs)
        lt.rebuild_language_token_index(token, main, fts)
        index_stats = [tuple(row) for row in token.execute(
            "SELECT token, df, idf FROM language_token_stats ORDER BY token"
        )]
        index_tokens = [tuple(row) for row in token.execute(
            "SELECT doc_id, token, tf, field FROM language_doc_tokens ORDER BY doc_id, token, field"
        )]
        index_norms = [tuple(row) for row in token.execute(
            "SELECT doc_id, norm, token_count FROM language_doc_norms ORDER BY doc_id"
        )]
        current = recommendations(main, fts, token)

        # Simulate a document-count change before batch finalization.
        doc_id = size + 1
        main.execute("INSERT INTO docs VALUES (?, ?, ?, ?)", (doc_id, "전문가이고", f"doc-{doc_id}", "2026-12-06"))
        main.execute("UPDATE wiki_meta SET value = '14'")
        main.execute("INSERT INTO doc_tags SELECT ?, id FROM tags WHERE name='Travel'", (doc_id,))
        fts.execute("INSERT INTO docs_fts (rowid, title, content) VALUES (?, ?, ?)",
                    (doc_id, "전문가이고", "전문가가 처리합니다 여행"))
        lt.upsert_language_doc_tokens(token, main, doc_id, "전문가이고", "전문가가 처리합니다 여행")

        stale = recommendations(main, fts, token)
        corpora.append(dict(docs=docs, stats=index_stats, tokens=index_tokens, norms=index_norms,
                            current=current, stale=stale))
    title = "\u001e 이 때 컨텐츠 옳바른 \t"
    return dict(
        token_cases=cases, term_limits=term_limits,
        spell=(title, spelling, lt.collect_korean_spell_issues(title, spelling),
               lt.apply_korean_spell_autofix(title, spelling)),
        requests=REQUESTS, corpora=corpora,
    )


def timed(samples, operation):
    measurements = []
    for _ in range(samples):
        before = time.perf_counter_ns()
        operation()
        measurements.append(time.perf_counter_ns() - before)
    return measurements


def benchmark():
    result = {}
    for size in (100, 1000, 10000):
        main, fts, token = databases(docs := corpus(size, long_docs=True))
        mixed = docs[0][2]
        lt.compute_doc_token_counters("Mixed document", mixed)

        def rebuild():
            lt.rebuild_language_token_index(token, main, fts)
            token.commit()

        result[str(size)] = {
            "tokenization": timed(101, lambda: lt.compute_doc_token_counters("Mixed document", mixed)),
            "rebuild": timed(5, rebuild),
            "recommendation": timed(21, lambda: recommendations(main, fts, token)),
        }
    return result


print(json.dumps(benchmark() if sys.argv[2] == "benchmark" else oracle(),
                 ensure_ascii=True, separators=(",", ":")))

