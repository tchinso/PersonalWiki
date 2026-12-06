# PersonalWiki Rust migration

- [x] Preserve and run the Python reference and its 42 tests.
- [x] Port language processing, token persistence, and recommendations.
- [x] Port SQLite storage, synchronization, FTS5 search, and database repair.
- [x] Port the Markdown parser, HTML rendering, and native AST v1.
- [x] Replace the HTTP server and Windows packaging.

## Architecture

| Crate | Responsibility |
|---|---|
| `wiki-language` | Tokenization and Korean spelling rules, SQLite token index, BM25 candidate selection, and TF-IDF recommendation scoring |
| `wiki-storage` | Main and derived SQLite databases, documents, sidecars, backlinks, FTS5, startup sync, and DBFix |
| `wiki-markdown` | CommonMark and PersonalWiki syntax, HTML rendering, native AST v1, and direct reference extraction |
| `wiki-server` | Axum HTTP routes, MiniJinja templates, embedded static assets, settings, and export |
| `wiki-client` | Windows Rust application, native AST renderer, loopback HTTP client, settings, and clipboard images |

Axum uses a small Tokio runtime. A bounded set of blocking jobs shares prepared SQLite connections and a single coordinator for mutations. Large token rebuilds process bounded batches in parallel and write SQLite rows in deterministic order. Suggestions use revision-scoped caches and query the token database without rebuilding it. The ZIP exporter writes the package to temporary storage and streams the finished archive.

Markdown and JSON remain the recoverable source for documents. The main database retains WAL with `FULL` synchronization, and derived databases retain WAL with `NORMAL` synchronization. A durable mutation journal records the original state and the expected main commit before document changes. Recovery uses it to reconcile Markdown, sidecars, and derived indexes. DBFix shares the same storage code, checkpoints databases before installing them, preserves readable IDs and metadata, and can roll back an interrupted database swap from its backup.

Browser Markdown escapes active raw HTML and event attributes. Search highlights escape source text in browser excerpts. The native API retains the legacy excerpt format and verifies the actual network peer before processing any native client request.

## Build and deploy

```powershell
.\build.ps1
.\build.ps1 -OutputRoot C:\staging\PersonalWiki -SkipClient
```

The default Rust build targets Windows x64 MSVC and requires Rust and the MSVC C++ tools. A Windows x64 GNU build is supported with GCC/MinGW-w64 and `-ServerTarget x86_64-pc-windows-gnu`. Use an ASCII Cargo target directory if the GNU linker cannot resolve a path containing non-ASCII characters. Run the same script with `-SkipServer` for a client-only build. The WinForms reference suite uses the .NET 8 SDK for comparison.

For deployment, stop the existing server and back up its data directory. Place `PersonalWiki.exe` and `PersonalWikiDBFix.exe` alongside the existing data. Start the server there, or use `PersonalWiki.exe --data-dir <path>`. Start DBFix only with the server stopped. The build can create a clean package under a new output root, and rebuilding an existing output uses default files only when a matching file is absent.

## Reproduce verification

```powershell
cargo test --workspace
dotnet run --project PersonalWikiClient.SmokeTests -c Release

python -m venv .venv
$reference = (Resolve-Path .venv\Scripts\python.exe).Path
& $reference -m pip install -r tests/reference/requirements.txt
& $reference tests/reference/run.py test
& $reference tests/reference/run.py build --output C:\staging\PersonalWiki-reference

$env:PERSONALWIKI_PYTHON_REFERENCE = $reference
$env:PERSONALWIKI_REFERENCE_PYTHON = $reference
cargo test -p wiki-language --test differential matches_python_reference -- --ignored
cargo test -p wiki-markdown --test differential

& $reference tests/backend_differential.py C:\staging\PersonalWiki-reference\PersonalWiki dist\PersonalWiki
& $reference benches/backend.py C:\staging\PersonalWiki-reference\PersonalWiki --docs 100 1000 10000 --output C:\staging\legacy-timings.json
& $reference benches/backend.py dist\PersonalWiki --docs 100 1000 10000 --output C:\staging\rust-timings.json
```

The end-to-end test also accepts `--csharp-smoke <built DLL>` to run the live client test. The Python reference, tests, and benchmark driver are development tools. A packaged server uses its embedded resources and bundled SQLite.

## Compatibility results

- All 42 original Python tests passed from the retained reference. The migration tests also opened a Python-created data directory in Rust, wrote to it, reopened it in Python, and checked all three databases with `PRAGMA quick_check`.
- The browser and native API differential covered document CRUD with Unicode slugs, validation and confirmations, tag routes, search, settings, previews, static and attachment responses, and HTML and ZIP exports. The original WinForms smoke suite and the live Rust server test passed.
- Native AST v1, direct references, and browser HTML matched all 50 tracked Markdown fixtures and all five example documents. In a separate 80-case audit, the two intentional HTML differences escaped active raw markup such as CSS and event attributes. Their native AST and direct references continued to match.
- Storage tests exercised Windows lock interoperation, failed SQLite commits, conflicting file state, interrupted document changes and database swaps, FTS row mismatches, and corrupt derived index recovery.

## Performance

The benchmark driver packaged the original source with its pinned PyInstaller and compared it to Windows x64 Rust release executables on an AMD Ryzen 5 4500U. The corpus mixes Korean, English, and Japanese, includes long syntax fixtures, and exercises broad BM25 queries and four concurrent search clients. Startup from an unindexed corpus and startup from existing indexes were timed separately. Measurements use the ordinary Windows file cache and include loopback HTTP. Memory and CPU counters cover the launched server process, including its threads. The legacy repair subprocess is outside those process counters.

### 10,000-document integration run

| Operation | Python | Rust |
|---|---:|---:|
| Fresh-corpus startup | 534.4 s | 438.2 s |
| Warm startup, median / p95 | 4.08 / 162.69 s | 1.05 / 1.53 s |
| Short HTML preview, median / p95 | 16.0 / 31.0 ms | 6.5 / 11.9 ms |
| Complex HTML preview, median / p95 | 54.3 / 61.3 ms | 9.8 / 20.3 ms |
| Native AST, median / p95 | 61.2 / 71.5 ms | 16.6 / 25.8 ms |
| Broad FTS search, median / p95 | 42.9 / 65.3 ms | 37.3 / 60.3 ms |
| Tag suggestions, median / p95 | 38.6 / 60.1 ms | 23.8 / 37.2 ms |
| Four concurrent searches, throughput | 38.8 requests/s | 35.6 requests/s |
| Create, median / p95 | 147.4 / 168.6 ms | 41.1 / 431.2 ms |
| Update, median / p95 | 138.6 / 181.5 ms | 44.2 / 83.4 ms |
| Delete, median / p95 | 94.2 / 254.1 ms | 18.4 / 30.9 ms |
| Startup after 20 external edits | 80.60 s | 3.57 s |
| Startup with forced token rebuild | 4.10 s | 2.59 s |
| Full DBFix rebuild | 128.41 s | 28.38 s |
| Idle working set / private memory | 57.9 / 50.3 MiB | 16.4 / 10.7 MiB |
| Peak working set during requests | 76.4 MiB | 28.1 MiB |
| Server CPU time during requests | 5.08 s | 0.89 s |

This run used the integration release before the final HTTP and Markdown edge-case fixes. Each request workload used 20 samples, with 10 per CRUD operation and 80 concurrent requests. The three-sample warm-start p95 and ten-sample CRUD p95 represent observed maxima. The disk-heavy measurements varied across runs. The 10,000-document run recorded slower four-client search throughput and a slower creation tail on Rust. The largest benchmark corpus contained 10,000 documents.

Component benchmarks with in-memory SQLite measured a 5.6× tokenization median improvement, a 1.7× index rebuild improvement, and a 1.9× recommendation improvement at 10,000 documents. The component report includes the query-plan check, sample counts, and the recommender tail results. [Language benchmarks](crates/wiki-language/README.md)

### Final-package runs

| Metric | Unit | Python, 100 | Rust, 100 | Python, 1,000 | Rust, 1,000 |
|---|---|---:|---:|---:|---:|
| Fresh-corpus startup | s | 6.32 | 3.48 | 21.19 | 24.92 |
| Warm startup | s | 0.52 / 2.05 | 0.51 / 0.51 | 0.54 / 11.70 | 0.52 / 0.54 |
| Short HTML preview | ms | 10.67 / 32.40 | 3.83 / 19.37 | 12.97 / 30.55 | 3.96 / 20.95 |
| Complex HTML preview | ms | 45.92 / 77.04 | 8.87 / 17.72 | 40.31 / 52.73 | 8.38 / 17.42 |
| Native AST | ms | 52.96 / 74.72 | 16.63 / 34.64 | 57.99 / 69.70 | 16.89 / 36.08 |
| Broad FTS search | ms | 15.03 / 30.44 | 9.31 / 25.97 | 22.34 / 30.51 | 15.57 / 34.57 |
| Selective FTS search | ms | 18.20 / 33.68 | 3.94 / 27.94 | 10.86 / 33.49 | 5.28 / 20.01 |
| Tag suggestions | ms | 18.94 / 33.33 | 6.64 / 29.24 | 24.42 / 36.51 | 10.33 / 33.16 |
| Four concurrent searches | requests/s | 98.4 | 276.0 | 85.0 | 135.1 |
| Create | ms | 90.38 / 176.01 | 29.82 / 56.02 | 98.30 / 111.84 | 31.45 / 50.34 |
| Update | ms | 89.31 / 106.13 | 33.74 / 51.30 | 98.68 / 110.72 | 32.21 / 40.74 |
| Delete | ms | 61.91 / 71.08 | 16.74 / 36.27 | 65.34 / 76.54 | 22.91 / 52.38 |
| Startup after external edits | s | 1.54 | 1.02 | 4.59 | 1.02 |
| Startup with forced token rebuild | s | 0.51 | 0.53 | 1.04 | 0.52 |
| Full DBFix rebuild | s | 2.20 | 0.45 | 10.73 | 0.87 |
| Idle working set | MiB | 47.3 | 8.7 | 48.6 | 9.6 |
| Idle private memory | MiB | 41.9 | 2.3 | 44.3 | 3.3 |
| Peak working set | MiB | 70.0 | 13.7 | 81.2 | 16.4 |
| Server CPU time | CPU s | 1.203 | 0.078 | 1.672 | 0.234 |

Latency pairs show median / p95. Final builds improved the measured 1,000-document request medians, with a 3.7-second increase in fresh-corpus startup and a 4.1-millisecond increase in broad-search p95. Those measurements include the local filesystem and loopback transport.

### Windows release profile

| Backend package | Server EXE | DBFix EXE | Required runtime files | Total |
|---|---:|---:|---:|---:|
| Python (PyInstaller) | 5.50 MiB | 9.52 MiB | 20.78 MiB | 35.80 MiB |
| Rust (release) | 10.33 MiB | 5.11 MiB | 0.00 MiB | 15.44 MiB |
| Rust (release-size) | 6.02 MiB | 3.07 MiB | 0.00 MiB | 9.09 MiB |

The Windows package uses `release` with thin LTO and stripped symbols. At 1,000 documents its broad-search median was 15.57 ms and its four-client throughput was 135.1 requests/s. The `release-size` build measured 26.88 ms and 88.9 requests/s. The smaller profile is available through `-ServerProfile release-size`. Both builds and the self-contained WinForms client were verified as Windows x64 PE files. The backend builds and live verification used the GNU toolchain.

Browser previews serialize nested JSON values as JSON text. The browser editor and native client submit Markdown strings.

## Rust desktop client and independent review

The Windows desktop client now uses the same native AST v1 contract. It reads existing client settings, sends wiki requests to the fixed loopback origin, and renders documents and previews directly. The navigation list renders visible rows. Document layout reuses offscreen measurements after the first pass, and a bounded image queue and texture cache limit background work and memory. Document editing, download, and decode work leave the UI thread available for input.

An independent Astra review reproduced backend issues with unavailable Markdown, bulk external renames, orphan sidecars, unowned temporary files, edit validation, and image export. The fixes prevent writes to missing source documents, preserve IDs and titles across matched bulk renames, allocate around unowned sidecars, preserve unrelated temporary files, retain the submitted title after validation, and resolve HTML-escaped asset paths with query strings and fragments. A case-insensitive slug lookup index also preserves existing uniqueness rules and avoids an index scan. On 20,000 synthetic documents, the median SQLite lookup for three references went from 2.247 ms to 0.007 ms.

The client also closes the previous editor and preview when changing ports, isolates undo state per editing session, handles image-only paste on the Windows key release, and supports cancellation during attachment downloads.

The Windows x64 Rust client is 10.35 MiB. The packaged WinForms reference was 167.87 MiB. Twenty Rust client tests passed, including compact layout in a tall viewport, rendering the reference AST fixture, clipboard WebP encoding, local URL handling, and isolated editor state. The final focused renderer suite also passed its image aspect-ratio regression. A 1,500-paragraph headless debug test measured 1,025 ms median for forced layout and 30 ms for cached visible redraw. This compares two paths in the Rust renderer.

The Windows desktop test opened a document with Korean and Japanese text, exercised native preview, and saved an edited title through the localhost API. The server returned the new title and the original Markdown body. The Windows package was tested with disposable settings, databases, and attachments.
