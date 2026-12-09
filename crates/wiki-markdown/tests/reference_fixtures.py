"""Print Markdown fixtures using the preserved Python backend."""

import json
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[3]
for candidate in (ROOT, ROOT / "tests" / "reference", ROOT / "tests" / "reference" / "python"):
    if (candidate / "markdown_engine.py").is_file():
        sys.path.insert(0, str(candidate))
        break
from markdown_engine import MarkdownEngine, extract_reference_targets


DIRECTORIES = {
    "known": "# Known",
    "template": "## Template heading\n\nTemplate **body**\n\n{{Circular}} and ||{{Circular}}||\n",
    "circular": "{{Template}}\n",
}


def resolve(reference):
    return {
        "Known": "known",
        "Template": "template",
        "Circular": "circular",
        "Broken File": "absent",
        "한글": "한글",
    }.get(reference)


def tag_docs(tag):
    if tag == "important":
        return [{"title": "Known", "slug": "known"}, {"title": "'한글' & 日本語", "slug": "한글"}]
    return []


def generate(include_corpus=False):
    fence = chr(96) * 3
    inputs = {
        "blank": "",
        "newlines": "\r\n\r\nfirst\r\n\r\n\rnext\n\n",
        "entities": "&amp; & &lt; &#39; &#x41; &copy; &invalid; <kbd>Ctrl</kbd> + <kbd>S</kbd>",
        "formatting": "Text **bold and *italic*** ~~strike~~ ==highlight **inside**== ||spoiler||",
        "nested emphasis": "*em **str** end* and **outer ==mark **inner**== outer**",
        "strikethrough delimiters": "~single~ ~~~foo~~~ ~~double~~",
        "hard and soft breaks": "line  \nline\\\nline\nlast",
        "escapes": r"\[[Known]] \{{Template}} \==mark== \||secret|| \*not bold\* \![[x.png]]",
        "escaped emphasis boundaries": r"normal \a \*foo*\!\? \&amp; **bold \*escaped**",
        "escaped wiki label emphasis": r"[[Known|\*escaped*]] ![[icon.png|\*alt]] ==escaped\== test==",
        "malformed": "==unclosed || {{ }} ![[ ]] [[[Known]]] \n [[file/|no file]]",
        "unicode toc": "{{TOC3}}\n\n# Straße 中文 日本語 한글\n\n## A &amp; B _x_\n\n# Straße 中文 日本語 한글\n\n#### Skip",
        "links": "[go](https://example.com \"Title & More\") [[Known|**Known**]] [[한글]] "
                 "[[file/re ports/a.pdf|Download]] [[https://example.com/a_(b)?q=1&x=2|away]] [[NEW !]]",
        "autolinks": "<user@example.test> <https://example.com> https://example.com/test).",
        "link references": "[a][id] [id] ![a][id] [b](u \"\")\n\n[id]: /hi\n",
        "reference padding": "[foo]\n\n[foo]:  \n /bar\n \"title\"\n\nlast",
        "link entity escaping": "[z](https://ex.test?a=&amp;amp; \"a &amp; b\") "
                                "<https://ex.test?a=&amp;amp;> [reference]\n\n[reference]: u \"a &amp; b\"",
        "shared reference definitions": "==[ref]== and ||[ref]||\n\n| [ref][] | quote |\n| --- | --- |\n"
                                        "| [ref][ref] | **[ref]** |\n\n[ref]: https://example.test \"a &amp; b\"",
        "images": "![*alternate*](a.png) ![[sub/도표 1.png|diagram & x]]\n\n![[abc.png,width=4,height=9000]]",
        "youtube": "intro\n![[youtube(abc123def, width=320, start=1:02)]]\n"
                   "![[youtube(abcdefgh,height=20,start=2:03:04)]]\n"
                   "![[youtube(invalid!)]]\n![[youtube()]]",
        "tags": "![[tag(important)]]\n![[TAG(empty)]]\n\nSee ![[tag(important)]]",
        "templates": "{{TOC}}\n\n# Main heading\n\n{{Template}}\n\n||{{Template}}||\n\nInline {{Template}} "
                     "and ||{{Circular}}||, followed by {{TOC1}}.\n\n{{Missing <&>}}\n\n{{Broken File}}",
        "malformed folded template": "||{{ }}|| then ||hi||",
        "callouts": "intro\n!!! note <unsafe>& text\n!!! note second 'line'\n!!! warn next\n",
        "callout inline syntax": "!!!info [[Known|**Wiki**]] ==mark== ||hide||\n"
                                 "!!!info \\[[Known]] ![[icon.png|Icon]] {{Template}}\n"
                                 "!!!warn `[[Known]]` [[Missing]]\n",
        "indented extensions": "    {{TOC}}\n    !!! note x\n    ![[abc123.webp,width=300]]\n",
        "variably sized table": "| A | B |\n| :--- | ---: |\n| one | two |\n| ----- | --- |\n| big | <br> |",
        "table rows with spans": "| A | B | C |\n| --- | --- | --- |\n| 1 | 2 | 3 |\n| ------ | --- |\n"
                                 "| 12 | 3 |\n| --------- |\n| **total** |",
        "table without outer pipes": "A | B\n---|:-----:\nfirst | one\\|two",
        "table code header": f"{chr(96)}A{chr(96)} | B\n---|-----\nAA|BB",
        "invalid table": "| A | B |\n| -- | --- |\n| text | x |\n",
        "consecutive invalid table": "x\n| a | b |\n| b | y |\n| --- | --- |\n| a | b |\n",
        "nested quotes": "> # Heading\n>\n> quoted *text*\n>\n> > nested\n> >\n> > {{TOC}}\n",
        "quoted indented code": ">     [x] foo\n>      more\n>\n> test",
        "ordered list": "3. alpha\n\n   another paragraph\n\n4. beta\n\n## title",
        "tasks": "- [x] done\n- [ ] open\n  - nested\n\n----\n",
        "empty tasks": "- [x] done\n- [ ]\n- [X]\ttab\n- [x]  ",
        "footnotes": "A[^one] B[^DoS] C[^one] D[^missing].\n\n[^DoS]: A **note**.\n\n"
                     "[^one]: Footnote.\n    More.\n\n    Last.\n",
        "footnote indentation": "abc [^a] \n\n[^a]: one\n  two\n   three\n\n    four\n\nlast",
        "unused footnote in a paragraph": "first\n[^unused]: unused\n\nlast\n",
        "single-line footnote list marker": "- note [^note]\n\n[^note]: - list item\n",
        "invalid whitespace in footnote labels": "A[^one two].\n\n[^one two]: still text",
        "footnote with content after the colon newline": "[^this]:\n    A first line after colon.\n\nParagraph [^this].",
        "footnote before regular text": "[^a]: a\n\nFirst text [^a]",
        "empty footnote": "[^empty]\n\n[^empty]:",
        "footnotes and references in custom markup": "==One [^n]==\n\n| A | B |\n| --- | --- |\n| [^n] | text |\n\n"
                                                    "[^n]: See [link].\n\n[link]: https://example.test",
        "setext headings": "Header **emphasis**\n==============\n\nsecond\n------",
        "literal code": f"# Heading\n\n{fence}text\n![[youtube(abcdef)]]\n{{{{Template}}}}\n{fence}\n\n"
                        f"    [[Known]]\n\nInline {chr(96)}[[Known]] {{{{TOC}}}} ==mark=={chr(96)}.",
        "fence info entities": f"{fence}rust text &amp;\nfoo\n\nline\n{fence}\n\n~~~ rust lang\nline\n~~~~~\n",
        "documented html": "<kbd>Ctrl</kbd> + <kbd>S</kbd> first<br>second\n\n<div><strong>Hello</strong></div>\n",
        "raw external link query": '<a href="https://example.test/?x=1&amp;y=2" title="Useful &amp; safe">go</a>',
    }
    if include_corpus:
        inputs.update(
            (f"repository document {path.name}", path.read_text(encoding="utf-8"))
            for path in sorted((ROOT / "doc").glob("*.md"))
        )
    callbacks = {
        "resolve_doc_reference": resolve,
        "read_document": DIRECTORIES.get,
        "list_tag_documents": tag_docs,
    }
    engine = MarkdownEngine()
    return [
        {
            "case": name,
            "source": source,
            "html": engine.render(source, **callbacks),
            "ast": engine.render_ast(source, **callbacks),
            "references": extract_reference_targets(source),
        }
        for name, source in inputs.items()
    ]


if __name__ == "__main__":
    print(json.dumps(generate("--corpus" in sys.argv), ensure_ascii=False, separators=(",", ":")))
