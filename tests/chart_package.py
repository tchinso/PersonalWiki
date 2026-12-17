"""Verify chart fences through the packaged Windows server and its exports.

Usage: python tests/chart_package.py <server distribution directory>
"""

import argparse
import io
import re
import sys
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from backend_harness import Backend, launch  # noqa: E402


FLOW = "시작 -> 요청 받기\n요청 받기 --성공--> 완료\n요청 받기 --실패--> 재시도\n"
PIE = "S&P500, 60\nCSI300, 20\nNifty50, 20\n"
XY = "월, l:게시물, 좋아요\n1월, 120, 300\n2월, 150, 420\n"
ERROR = "A -> B -> C\n"


def fenced(name, body):
    return "```" + name + "\n" + body + "```\n\n"


SAMPLE = (
    "# Chart package check\n\n"
    + fenced("flow", FLOW)
    + fenced("pie", PIE)
    + fenced("xy", XY)
    + fenced("flow", ERROR)
    + "```text\nordinary code\n```\n\n"
    + "Following paragraph.\n"
)


class ChartPackageTests(unittest.TestCase):
    server = None

    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory(prefix="personalwiki-charts-")
        self.addCleanup(self.scratch.cleanup)
        self.directory = Path(self.scratch.name) / "server"
        self.server.populate(self.directory)

    def assert_chart_html(self, html, where):
        self.assertEqual(
            re.findall(r'<figure class="wiki-chart wiki-chart--([^"]+)">', html),
            ["flow", "pie", "xy"],
            where,
        )
        self.assertEqual(html.count("<figure "), 3, where)
        self.assertIn("<svg ", html, where)
        for text in ["시작", "요청 받기", "완료", "재시도", "성공", "실패"]:
            self.assertIn(f">{text}</text>", html, f"{where}: {text}")
        self.assertIn(">S&amp;P500 60 (60%)</text>", html, where)
        self.assertIn(">CSI300 20 (20%)</text>", html, where)
        self.assertIn(">Nifty50 20 (20%)</text>", html, where)
        self.assertIn(">게시물</text>", html, where)
        self.assertIn(">좋아요</text>", html, where)
        self.assertNotIn("l:게시물", html, where)
        self.assertIn('class="wiki-chart-error"', html, where)
        self.assertIn(
            "차트를 표시할 수 없습니다. 1번째 줄: 화살표(-&gt;)는 한 줄에 정확히 하나여야 합니다.",
            html,
            where,
        )
        self.assertIn(
            '<pre><code class="language-flow">A -&gt; B -&gt; C\n</code></pre>',
            html,
            where,
        )
        self.assertIn(
            '<pre><code class="language-text">ordinary code\n</code></pre>',
            html,
            where,
        )
        self.assertIn("<p>Following paragraph.</p>", html, where)
        figures = re.findall(
            r'<figure class="wiki-chart wiki-chart--[^"]+">.*?</figure>', html, re.DOTALL
        )
        self.assertEqual(len(figures), 3, where)
        for figure in figures:
            self.assertNotIn("<script", figure, where)
            for value in re.findall(
                r'(?:src|xlink:href|href)\s*=\s*"([^"]*)"', figure
            ):
                lowered = value.lower()
                self.assertFalse(
                    lowered.startswith(("http:", "https:", "//")),
                    f"{where}: external chart resource {value}",
                )

    def test_charts_through_preview_document_ast_and_exports(self):
        with launch(self.directory) as wiki:
            html = wiki.call("/preview", "POST", body={"content": SAMPLE})[2]["html"]
            self.assert_chart_html(html, "preview")

            created = wiki.call(
                "/api/client/documents",
                "POST",
                body={
                    "title": "Chart package document",
                    "tags": ["charts", "markdown"],
                    "content": SAMPLE,
                    "save_as_is": True,
                },
                expected=201,
            )[2]
            self.assertEqual(created["api_version"], 1)
            slug = created["document"]["slug"]
            page = wiki.call(f"/doc/{slug}")[2]
            self.assert_chart_html(page, "saved document")

            rendered = wiki.call(
                "/api/client/render", "POST", body={"content": SAMPLE}
            )[2]
            self.assertEqual(rendered["api_version"], 1)
            fetch = wiki.call(f"/api/client/documents/{slug}")[2]
            self.assertEqual(fetch["api_version"], 1)
            bootstrap = wiki.call("/api/client/bootstrap")[2]
            self.assertEqual(bootstrap["api_version"], 1)
            self.assertEqual(
                bootstrap["ast"],
                {"available": True, "format": "personalwiki-native-ast-v1"},
            )
            for payload, name in [(rendered, "render"), (fetch, "document")]:
                blocks = [
                    node
                    for node in payload["ast"]
                    if node["type"] == "block_code"
                    and node["attrs"].get("info") in {"flow", "pie", "xy"}
                ]
                self.assertEqual(
                    [node["attrs"]["info"] for node in blocks],
                    ["flow", "pie", "xy", "flow"],
                    name,
                )
                for node, source in zip(blocks, [FLOW, PIE, XY, ERROR]):
                    self.assertEqual(node["attrs"]["style"], "fenced", name)
                    self.assertEqual(node["text"], source, name)

            form = {"document_address": f"/doc/{slug}"}
            single = wiki.call(
                "/tool/package/export",
                "POST",
                form={**form, "export_format": "html", "confirmed_files": "1"},
            )[2]
            self.assert_chart_html(single, "single html")
            self.assertIn("<style>", single)
            archive = wiki.call(
                "/tool/package/export",
                "POST",
                form={**form, "export_format": "zip"},
            )[2]
            with ZipFile(io.BytesIO(archive)) as package:
                names = sorted(package.namelist())
                self.assertIn("index.html", names)
                self.assertIn("assets/style.css", names)
                html = package.read("index.html").decode("utf-8")
                self.assert_chart_html(html, "zip index.html")
                css = package.read("assets/style.css").decode("utf-8")
                self.assertIn(".wiki-chart", css)
                self.assertIn(".wiki-chart-error", css)
                self.assertIn("overflow-x: auto", css)
                self.assertIn('href="assets/style.css"', html)
            self.assertIn("http://www.w3.org/2000/svg", html)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("distribution", type=Path)
    args, units = parser.parse_known_args()
    ChartPackageTests.server = Backend(args.distribution)
    unittest.main(argv=[__file__, *units], verbosity=2)
