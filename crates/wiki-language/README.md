# Language processing and recommendation

The tokenizer preserves the v7 persistent token format and the separate title and content frequencies. It uses bounded input, borrowed stems, precompiled matching, and partial token ranking. A token rebuild reads batches of at most 24 documents and writes from one thread. Up to four workers tokenize larger batches. SQLite retains the covering `(token, doc_id, tf)` index for candidate retrieval and computes persisted cosine scores.

Recommendation requests read from the current corpus without writing to the indexes. Corpus revisions scope cached recommendations. Document-count changes invalidate persisted IDF and norm calculations until batch finalization. A count that returns to its prior value still uses the current-IDF scorer. Each token update runs under a savepoint so failures can roll back token and DF changes together.

## Verification

Set `PERSONALWIKI_PYTHON_REFERENCE` to a Python interpreter. The differential tests look for the retained implementation in `tests/reference`. Set `PERSONALWIKI_PYTHON_REFERENCE_DIR` to use another directory containing `language_tools.py`.

```powershell
cargo test -p wiki-language
cargo test -p wiki-language --test differential matches_python_reference -- --ignored
cargo test -p wiki-language --release --test differential compare_language_benchmarks -- --ignored --nocapture
```

The differential test compares multilingual token sequences, frequency bounds, 512/768/1024-term retention, all 204 spelling rules, persisted token rows, document frequencies, IDFs, document norms, and tag ordering with both current and stale persisted IDFs. The cosine-score test uses reference values from both Python scorers. The rollback test injects a SQLite error after token frequencies have been updated.

## Windows benchmark

These are wall-clock milliseconds from one release run on a Ryzen 5 4500U with Python 3.13.17 and its SQLite 3.50.4, using synthetic in-memory corpora on the same machine. Each corpus has mixed Korean, English, and Japanese notes. Roughly 5% of the notes contain 50 lines of repeated content and 400 extra terms. Tokenization times one representative long note for 101 samples. Token rebuilds run five times per size. The recommendation benchmark times a six-query batch over 21 samples and clears the result cache before each batch.

| Documents | Operation | Python p50 / p95 ms | Rust p50 / p95 ms |
|---:|---|---:|---:|
| 100 | Tokenize long note | 1.525 / 7.637 | 0.281 / 0.334 |
| 100 | Rebuild token index | 49.576 / 90.653 | 17.770 / 23.479 |
| 100 | Recommend tags | 7.219 / 16.754 | 2.784 / 5.065 |
| 1,000 | Tokenize long note | 1.494 / 5.966 | 0.283 / 1.055 |
| 1,000 | Rebuild token index | 408.140 / 468.569 | 208.325 / 316.045 |
| 1,000 | Recommend tags | 30.616 / 55.068 | 13.898 / 77.480 |
| 10,000 | Tokenize long note | 1.524 / 3.546 | 0.271 / 0.377 |
| 10,000 | Rebuild token index | 4,685.040 / 4,835.440 | 2,745.923 / 2,977.865 |
| 10,000 | Recommend tags | 95.830 / 140.435 | 51.719 / 64.197 |

A second run measured the 1,000-document recommendation at 27.586 / 53.320 ms in Python and 14.693 / 20.344 ms in Rust. The same run measured 100-document recommendation p95 at 35.572 ms in Python and 37.749 ms in Rust. The machine was also running builds. Tail latency on small corpora varied between runs.

