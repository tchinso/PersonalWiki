"""Measure packaged Windows servers with the same local HTTP and SQLite workload."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import ctypes
from ctypes import wintypes
import json
import math
from pathlib import Path
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from backend_harness import Backend, ROOT, launch


API = "/api/client"
WORKLOAD = "# Cache design\n\nThe SQLite compiler indexes messages, caches queries, 검색 기술.\n"
COMPLEX = next((ROOT / "doc").glob("*설명서.md")).read_text(encoding="utf-8")
EXPANDED = "\n\n".join([COMPLEX] * 5)


class MemoryCounters(ctypes.Structure):
    _fields_ = [
        ("length", wintypes.DWORD),
        ("faults", wintypes.DWORD),
        ("peak_working", ctypes.c_size_t),
        ("working", ctypes.c_size_t),
        ("peak_paged", ctypes.c_size_t),
        ("paged", ctypes.c_size_t),
        ("peak_nonpaged", ctypes.c_size_t),
        ("nonpaged", ctypes.c_size_t),
        ("paging", ctypes.c_size_t),
        ("peak_paging", ctypes.c_size_t),
        ("private", ctypes.c_size_t),
    ]


def resources(process):
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    memory = kernel.K32GetProcessMemoryInfo
    memory.argtypes = [wintypes.HANDLE, ctypes.POINTER(MemoryCounters), wintypes.DWORD]
    cpu = kernel.GetProcessTimes
    cpu.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
    counters = MemoryCounters()
    counters.length = ctypes.sizeof(counters)
    times = [wintypes.FILETIME() for _ in range(4)]
    handle = process._handle
    if not memory(handle, ctypes.byref(counters), counters.length) or not cpu(handle, *map(ctypes.byref, times)):
        raise ctypes.WinError(ctypes.get_last_error())
    seconds = sum((field.dwHighDateTime << 32) + field.dwLowDateTime for field in times[2:]) / 10_000_000
    return counters.working, counters.peak_working, counters.private, seconds


def measure(samples, run, *, workers=1):
    def timed(index):
        start = time.perf_counter()
        run(index)
        return (time.perf_counter() - start) * 1000

    start = time.perf_counter()
    if workers == 1:
        times = [timed(index) for index in range(samples)]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            times = list(pool.map(timed, range(samples)))
    throughput = samples / (time.perf_counter() - start)
    return latency(times) | {"requests_per_second": round(throughput, 1)}


def latency(times):
    ordered = sorted(times)
    return {
        "n": len(times),
        "median_ms": round(statistics.median(times), 2),
        "p95_ms": round(ordered[math.ceil(len(times) * 0.95) - 1], 2),
    }


def seed(directory, count):
    docs = directory / "doc"
    meta = docs / "json"
    meta.mkdir(parents=True)
    for index in range(count):
        topic = ["compiler", "memory", "database", "diffusion", "벚꽃", "그림", "日本語"][index % 7]
        name = f"entry-{index:06}"
        body = WORKLOAD + f"\nTopic {topic}, category {index % 31}, 한국어부터 한글일수록.\n"
        if index % 50 == 0:
            body += COMPLEX
        (docs / f"{name}.md").write_text(body, encoding="utf-8")
        (meta / f"{name}.json").write_text(json.dumps({
            "slug": name, "title": f"Entry {index:06}", "tags": [topic, f"tag-{index % 31}"],
            "created_at": "2026-01-01T00:00:00", "updated_at": "2026-01-01T00:00:00",
        }, ensure_ascii=False), encoding="utf-8")


def run(backend, docs, samples):
    with tempfile.TemporaryDirectory(prefix="personalwiki-bench-") as scratch:
        directory = Path(scratch)
        backend.populate(directory)
        seed(directory, docs)
        metrics = {}
        with launch(directory) as first:
            metrics["cold_start_fresh_corpus_ms"] = round(first.startup_ms, 2)
            metrics["cold_start_resources"] = resources(first.process)
        warm_times = []
        for _ in range(2):
            with launch(directory) as warm:
                warm_times.append(warm.startup_ms)
        with launch(directory) as wiki:
            warm_times.append(wiki.startup_ms)
            metrics["warm_start"] = latency(warm_times)
            working, _, private, cpu_before = resources(wiki.process)
            metrics["idle_working_set_bytes"] = working
            metrics["idle_private_bytes"] = private
            wiki.call(f"{API}/documents?limit=1")
            metrics["render_short"] = measure(samples, lambda _: wiki.call("/preview", "POST", body={"content": WORKLOAD}))
            metrics["render_complex"] = measure(samples, lambda _: wiki.call("/preview", "POST", body={"content": EXPANDED}))
            metrics["native_ast"] = measure(samples, lambda _: wiki.call(f"{API}/render", "POST", body={"content": EXPANDED}))
            metrics["search"] = measure(samples, lambda _: wiki.call(f"{API}/search?q=SQLite+AND+compiler"))
            metrics["search_selective"] = measure(samples, lambda _: wiki.call(
                f"{API}/search?q=diffusion+AND+category+AND+27"))
            metrics["recommendation_varied"] = measure(samples, lambda index: wiki.call(
                f"{API}/tag-suggestions", "POST", body={"title": f"Cache {chr(65 + index % 26)}", "content": WORKLOAD + f" topic {index}"}))
            metrics["concurrent_search"] = measure(samples * 4, lambda _: wiki.call(
                f"{API}/search?q=SQLite+AND+compiler"), workers=4)
            count = min(samples, 10)
            entries = [None] * count

            def create(index):
                _, _, payload = wiki.call(f"{API}/documents", "POST", body={
                    "title": f"Bench document {index:04}", "content": WORKLOAD,
                    "tags": ["benchmark", "bench-cache"], "save_as_is": True,
                }, expected=201)
                entries[index] = payload["document"]["slug"]

            metrics["create"] = measure(count, create)
            metrics["update"] = measure(count, lambda index: wiki.call(f"{API}/documents/{entries[index]}", "PUT", body={
                "title": f"Bench document {index:04}", "content": WORKLOAD + "Another paragraph.",
                "tags": ["benchmark", "bench-cache"], "save_as_is": True,
            }))
            metrics["delete"] = measure(count, lambda index: wiki.call(f"{API}/documents/{entries[index]}", "DELETE"))
            _, peak, _, cpu_after = resources(wiki.process)
            metrics["peak_working_set_bytes"] = peak
            metrics["workload_cpu_seconds"] = round(cpu_after - cpu_before, 3)

        for index in range(min(docs, 20)):
            path = directory / "doc" / f"entry-{index:06}.md"
            path.write_text(path.read_text(encoding="utf-8") + "\nExternal edit.", encoding="utf-8")
        with launch(directory) as sync:
            metrics["incremental_start_ms"] = round(sync.startup_ms, 2)

        with closing(sqlite3.connect(directory / "wiki_token.db")) as token:
            token.execute("DELETE FROM language_index_meta WHERE key = 'tokenizer_version'")
            token.commit()
        with launch(directory) as token:
            metrics["token_rebuild_start_ms"] = round(token.startup_ms, 2)

        start = time.perf_counter()
        result = subprocess.run([directory / "PersonalWikiDBFix.exe"], cwd=directory,
                                capture_output=True, timeout=600)
        if result.returncode:
            raise RuntimeError((result.stdout + result.stderr).decode("utf-8", "replace"))
        metrics["dbfix_ms"] = round((time.perf_counter() - start) * 1000, 2)
        return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("distribution", type=Path)
    parser.add_argument("--docs", type=int, nargs="+", default=[100, 1000, 10000])
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    backend = Backend(args.distribution)
    result = {"distribution": str(backend.distribution), "bytes": backend.executable_bytes(), "corpora": {}}
    for count in args.docs:
        result["corpora"][count] = run(backend, count, args.samples)
        report = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
        if args.output:
            args.output.write_text(report, encoding="utf-8")
        print(report, flush=True)


if __name__ == "__main__":
    main()
