"""Compare two packaged backends over HTTP and open each other's SQLite files."""

import argparse
from contextlib import closing
from html.parser import HTMLParser
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from urllib.parse import quote
from zipfile import ZipFile

from backend_harness import Backend, ROOT, launch


API = "/api/client"
SYNTAX = next((ROOT / "doc").glob("*설명서.md"))
TITLE = "混合 위키 SQLite"
MASTER = (
    "# A heading\n\nA [[Home|start]] and [[아직 없음]]. ==mark== and ||secret||.\n\n"
    "> [!NOTE]\n> Callout.\n\n![[strawberry.webp|딸기, width=160]]\n\n"
    "[[file/safe.txt]]\n\n`[[Ignored in code]]`\n"
)


class HtmlContract(HTMLParser):
    """Compare HTML elements and meaningful text independent of template indentation."""

    def __init__(self, text, port):
        super().__init__()
        self.items = []
        self.raw = 0
        self.port = str(port)
        # The loopback HTTP filter injects a script carrying the request
        # address in plain and encoded form. Ports are test-run identifiers.
        self.feed(text.replace(f"127.0.0.1:{port}", "127.0.0.1:PORT")
                  .replace(f"127.0.0.1%3A{port}", "127.0.0.1%3APORT"))

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "data-initial" in attrs:
            attrs["data-initial"] = json.dumps(json.loads(attrs["data-initial"]))
        if tag == "input" and attrs.get("id") == "server-port" and attrs.get("value") == self.port:
            attrs["value"] = "PORT"
        self.items.append((tag, tuple(sorted((name, value or "") for name, value in attrs.items()))))
        if tag in ("pre", "textarea"):
            self.raw += 1

    def handle_endtag(self, tag):
        self.items.append(("/" + tag,))
        if tag in ("pre", "textarea"):
            self.raw -= 1

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)

    def handle_data(self, data):
        if self.raw:
            self.items.append(data.replace("\r\n", "\n"))
        elif data.strip():
            self.items.append(" ".join(data.split()))


def normalize_times(obj):
    if isinstance(obj, dict):
        return {key: "<timestamp>" if key in ("created_at", "updated_at") and value is not None
                else normalize_times(value) for key, value in obj.items()}
    if isinstance(obj, list):
        return [normalize_times(value) for value in obj]
    return obj


def seed(directory):
    shutil.copytree(ROOT / "doc", directory / "doc")
    (directory / "img").mkdir()
    shutil.copy2(ROOT / "img" / "strawberry.webp", directory / "img")
    (directory / "file").mkdir()
    (directory / "file" / "safe.txt").write_bytes(b"attachment fixture\n")
    (directory / "wikisettings.cfg").write_text(
        "# settings fixture\nport=6885\n; preserved\ncustom_key=1\n"
        "browser_font=system\n", encoding="utf-8")


def copy_data(source, destination):
    for name in ("doc", "img", "file"):
        shutil.copytree(source / name, destination / name)
    for name in ("wiki.db", "wiki_fts.db", "wiki_token.db", "wikisettings.cfg"):
        current = source / name
        shutil.copy2(current, destination / name)
        # The harness terminates the server, so its WAL may hold the latest commit.
        wal = source / f"{name}-wal"
        if wal.exists():
            shutil.copy2(wal, destination / wal.name)


def quick_check(directory):
    for name in ("wiki.db", "wiki_fts.db", "wiki_token.db"):
        with closing(sqlite3.connect(directory / name)) as db:
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",), name


class DifferentialTests(unittest.TestCase):
    maxDiff = 1800

    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory(prefix="personalwiki-diff-")
        self.addCleanup(self.scratch.cleanup)
        self.base = Path(self.scratch.name)
        self.left = self.base / "python"
        self.right = self.base / "rust"
        self.legacy.populate(self.left)
        self.rust.populate(self.right)
        seed(self.left)
        seed(self.right)

    def create_case(self, wiki):
        submitted = {"title":TITLE, "tags":["SQLite", "한국어", "日本語"], "content":MASTER, "save_as_is":True}
        return wiki.call(f"{API}/documents", "POST", body=submitted, expected=201)[2]

    def test_api_and_browser(self):
        with launch(self.left) as left, launch(self.right) as right:
            cases = [
                (f"{API}/bootstrap", {}),
                (f"{API}/documents?limit=2&offset=1", {}),
                (f"{API}/documents?limit=0", {"expected":400}),
                (f"{API}/documents?offset=-1", {"expected":400}),
                (f"{API}/documents?offset=99999999999999999999", {"expected":400}),
                (f"{API}/tags", {}),
                (f"{API}/tags/absent/documents", {}),
                (f"{API}/documents/missing", {"expected":404}),
                (f"{API}/documents", {"method":"POST", "body":[], "expected":400}),
                (f"{API}/documents", {"method":"POST", "body":{}, "expected":400}),
                (f"{API}/documents", {"method":"POST", "body":{"title":"Tag test"}, "expected":409}),
                (f"{API}/documents", {"method":"POST", "body":{"title":"그 동안 한 동안","tags":["one","two"]}, "expected":409}),
                (f"{API}/search?q=(", {"expected":400}),
                (f"{API}/tag-suggestions", {"method":"POST", "body":{"title":"x","tags":[1]}, "expected":400}),
                (f"{API}/render", {"method":"POST", "body":{"content":3}, "expected":400}),
                (f"{API}/bootstrap", {"headers":{"Forwarded":"for=127.0.0.1"}, "expected":403}),
                (f"{API}/bootstrap", {"headers":{"X-Forwarded-Host":"external.example"}, "expected":403}),
            ]
            for path, options in cases:
                with self.subTest(path=path, options=options):
                    self.assertEqual(left.call(path, **options)[2], right.call(path, **options)[2])
            created = self.create_case(left)
            self.assertEqual(normalize_times(created), normalize_times(self.create_case(right)))
            slug = quote(created["document"]["slug"], safe="")
            for path in [f"{API}/documents/{slug}", f"{API}/search?q=SQLite", f"{API}/search?q=SQLite+AND+heading",
                         f"{API}/tags/SQLite", f"{API}/tags/SQLite/documents"]:
                with self.subTest(path=path):
                    self.assertEqual(normalize_times(left.call(path)[2]), normalize_times(right.call(path)[2]))

            for pattern in ("## Mixed 日本語\n\nA **bold** paragraph with \nsoft break.\n",
                            "# No template\n[[Missing|display]]\n\n~~~md\n[[ignored]]\n~~~\n",
                            MASTER, SYNTAX.read_text(encoding="utf-8")):
                with self.subTest(content=pattern[:65]):
                    self.assertEqual(left.call(f"{API}/render", "POST", body={"content":pattern})[2],
                                     right.call(f"{API}/render", "POST", body={"content":pattern})[2])
            for path in ("/", f"/doc/{slug}", f"/edit/{slug}", "/tag/SQLite", "/search?q=SQLite", "/new?title=Existing",
                         "/settings", "/tool/table"):
                with self.subTest(page=path):
                    reference = left.call(path)[2]
                    native = right.call(path)[2]
                    if path in ("/", f"/doc/{slug}", "/tag/SQLite", "/search?q=SQLite"):
                        # The new record is saved by both servers a few milliseconds apart.
                        timestamp = created["document"]["created_at"][:16].replace("T", " ")
                        native_timestamp = right.call(f"{API}/documents/{slug}")[2]["document"]["created_at"][:16].replace("T", " ")
                        reference = reference.replace(timestamp, "<!--RECENT-->")
                        native = native.replace(native_timestamp, "<!--RECENT-->")
                    self.assertEqual(HtmlContract(reference, left.port).items, HtmlContract(native, right.port).items)

            address = {"document_address": f"/doc/{slug}"}
            self.assertEqual(left.call("/api/package/check", "POST", body=address)[2],
                             right.call("/api/package/check", "POST", body=address)[2])
            for wiki in (left, right):
                wiki.call("/tool/package/export", "POST", form={**address, "export_format":"html"}, expected=409)
            form = {**address, "export_format":"zip"}
            archives = [ZipFile(io.BytesIO(wiki.call("/tool/package/export", "POST", form=form)[2]))
                        for wiki in (left, right)]
            with archives[0] as expected, archives[1] as actual:
                self.assertEqual(sorted(expected.namelist()), sorted(actual.namelist()))
                for entry in expected.namelist():
                    if entry != "index.html":
                        self.assertEqual(expected.read(entry), actual.read(entry))
                archive_html = [archive.read("index.html").decode() for archive in (expected, actual)]
            inline = [
                wiki.call("/tool/package/export", "POST", form={
                    **address, "export_format":"html", "confirmed_files":"1",
                })[2]
                for wiki in (left, right)
            ]
            for payload in (archive_html, inline):
                for index, wiki in enumerate((left, right)):
                    stored = wiki.call(f"{API}/documents/{slug}")[2]["document"]
                    for field in ("created_at", "updated_at"):
                        payload[index] = payload[index].replace(stored[field], "TIMESTAMP")
                self.assertEqual(HtmlContract(payload[0], left.port).items, HtmlContract(payload[1], right.port).items)
            self.assertIn("data:image/webp;base64,", inline[1])
            update = {"title":TITLE + " 수정", "content":"Example 日本語.", "tags":["tag", "other"], "save_as_is":True}
            updated = [wiki.call(f"{API}/documents/{slug}", "PUT", body=update)[2] for wiki in (left, right)]
            self.assertEqual(normalize_times(updated[0]), normalize_times(updated[1]))
            new_slug = quote(updated[0]["document"]["slug"], safe="")
            self.assertEqual(left.call(f"{API}/documents/{new_slug}", "DELETE")[2],
                             right.call(f"{API}/documents/{new_slug}", "DELETE")[2])
        quick_check(self.left)
        quick_check(self.right)

    def test_cross_backend_files_and_settings(self):
        with launch(self.left) as wiki:
            created = self.create_case(wiki)
            key = quote(created["document"]["slug"], safe="")
            previous = wiki.call(f"{API}/documents/{key}")[2]
            previous_search = wiki.call(f"{API}/search?q=SQLite")[2]
        forward = self.base / "forward"
        self.rust.populate(forward)
        copy_data(self.left, forward)
        with launch(forward) as wiki:
            self.assertEqual(previous, wiki.call(f"{API}/documents/{key}")[2])
            self.assertEqual(previous_search, wiki.call(f"{API}/search?q=SQLite")[2])
            form = {"port": str(wiki.port), "browser_font":"custom", "browser_font_custom":"맑은 고딕"}
            status, headers, _ = wiki.call("/settings", "POST", form=form, expected=302)
            self.assertEqual(headers["Location"], "/settings?saved=1&restart_required=0")
            self.assertIn('"맑은 고딕", Inter', wiki.call("/settings")[2])
            wiki.call("/settings", "POST", form={**form, "browser_font_custom":"<style>"})
            self.assertIn("custom_key=1", (forward / "wikisettings.cfg").read_text(encoding="utf-8"))
            new = wiki.call(f"{API}/documents", "POST", body={
                "title":"Reverse compatibility", "content":"Footnote.\n", "tags":["old", "new"],
                "save_as_is":True,
            }, expected=201)[2]["document"]
        reverse = self.base / "reverse"
        self.legacy.populate(reverse)
        copy_data(forward, reverse)
        with launch(reverse) as wiki:
            self.assertEqual(new, wiki.call(f"{API}/documents/{new['slug']}")[2]["document"])
            self.assertIn('"맑은 고딕", Inter', wiki.call("/settings")[2])
        for directory in (forward, reverse):
            quick_check(directory)

    def test_http_limits_and_asset_cache(self):
        with launch(self.left) as left, launch(self.right) as right:
            preview = [wiki.call("/preview", "POST", raw=b'\xef\xbb\xbf{"content":"# BOM"}',
                                 headers={"Content-Type":"application/json"})[2] for wiki in (left, right)]
            self.assertEqual(*preview)
            for wiki in (left, right):
                for route in ("/static/style.css", "/file/safe.txt", "/favicon.ico"):
                    headers = wiki.call(route)[1]
                    self.assertTrue(headers["ETag"])
                    wiki.call(route, headers={"If-None-Match":headers["ETag"]}, expected=304)
                wiki.call("/static/style.css", headers={"Range":"bytes=0-7"}, expected=206)
                _, _, raw = wiki.call("/file/safe.txt", headers={"Range":"bytes=0-3"}, expected=206)
                self.assertEqual(raw, "atta")
                _, headers, _ = wiki.call(f"{API}/documents", "OPTIONS")
                self.assertEqual({value.strip() for value in headers["Allow"].split(",")},
                                 {"GET", "HEAD", "POST", "OPTIONS"})

            def multipart(fields):
                boundary = b"pw-boundary"
                entries = [b"--" + boundary + b'\r\nContent-Disposition: form-data; name="'
                           + key.encode() + b'"\r\n\r\n' + value.encode() + b"\r\n"
                           for key, value in fields]
                return b"".join(entries) + b"--" + boundary + b"--\r\n"

            headers = {"Content-Type":"multipart/form-data; boundary=pw-boundary"}
            for wiki in (left, right):
                form = [("document_address", "/doc/home"), ("export_format", "zip")]
                wiki.call("/tool/package/export", "POST", raw=multipart([("ignore", "x" * 550_000), *form]),
                          headers=headers, expected=413)
                small_fields = [(f"unused_{index}", "x" * 430_000) for index in range(6)]
                wiki.call("/tool/package/export", "POST", raw=multipart([*small_fields, *form]), headers=headers)

    def test_live_csharp_client(self):
        if not self.csharp:
            self.skipTest("--csharp-smoke DLL was not supplied")
        with launch(self.right) as right:
            subprocess.run([self.dotnet, self.csharp, "--backend", f"http://127.0.0.1:{right.port}"],
                           check=True, timeout=120)

    def test_rust_missing_source_and_edit_validation(self):
        with launch(self.right) as wiki:
            payload = {"title": "Review draft", "content": "Original text", "tags": ["a", "b"],
                       "save_as_is": True}
            doc = wiki.call(f"{API}/documents", "POST", body=payload, expected=201)[2]["document"]
            slug = doc["slug"]
            edit = f"/edit/{slug}"
            fields = {"title": "Home", "content": "Changed text", "tags": "a,b",
                      "spellcheck_action": "save_as_is"}
            response = wiki.call(edit, "POST", form=fields)[2]
            inputs = [dict(item[1]) for item in HtmlContract(response, wiki.port).items
                      if isinstance(item, tuple) and item[0] == "input"]
            self.assertEqual(next(field["value"] for field in inputs if field.get("name") == "title"), "Home")
            markdown = self.right / "doc" / f"{slug}.md"
            markdown.unlink()
            wiki.call(f"/doc/{slug}", expected=409)
            wiki.call(edit, expected=409)
            wiki.call(edit, "POST", form={**fields, "title": doc["title"]}, expected=409)
            result = wiki.call(f"{API}/documents/{slug}", "PUT", body=payload, expected=409)[2]
            self.assertEqual(result["error_code"], "document_source_missing")
            self.assertFalse(markdown.exists())
            markdown.write_text("", encoding="utf-8")
            wiki.call(f"{API}/documents/{slug}", "PUT", body=payload)

    def test_rust_export_escaped_assets_and_url_suffixes(self):
        fixture = b"export fixture"
        (self.right / "img" / "a&b.png").write_bytes(fixture)
        with launch(self.right) as wiki:
            body = {"title": "Export assets", "content": "![image](/img/a&b.png?v=1&rev=2#part)",
                    "tags": ["a", "b"], "save_as_is": True}
            doc = wiki.call(f"{API}/documents", "POST", body=body, expected=201)[2]["document"]
            form = {"document_address": f"/doc/{doc['slug']}"}
            archive = wiki.call("/tool/package/export", "POST", form={**form, "export_format": "zip"})[2]
            with ZipFile(io.BytesIO(archive)) as package:
                self.assertEqual(package.read("assets/img/a&b.png"), fixture)
                self.assertIn(b'assets/img/a%26b.png?v=1&amp;rev=2#part', package.read("index.html"))
            inline = wiki.call("/tool/package/export", "POST", form={**form, "export_format": "html"})[2]
            self.assertIn('src="data:image/png;base64,ZXhwb3J0IGZpeHR1cmU=#part"', inline)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("legacy", type=Path)
    parser.add_argument("rust", type=Path)
    parser.add_argument("--dotnet", default="dotnet")
    parser.add_argument("--csharp-smoke", type=Path)
    args, unittest_args = parser.parse_known_args()
    DifferentialTests.legacy = Backend(args.legacy)
    DifferentialTests.rust = Backend(args.rust)
    DifferentialTests.dotnet = args.dotnet
    DifferentialTests.csharp = args.csharp_smoke
    unittest.main(argv=[__file__, *unittest_args])
