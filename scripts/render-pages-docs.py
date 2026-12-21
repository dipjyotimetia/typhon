#!/usr/bin/env python3
"""Render the tracked user-facing Markdown files into the assembled Pages site's reference library.

Contributor and agent notes, CI templates, prototypes and the site's own
README are left out (EXCLUDE_FILES, EXCLUDE_PREFIXES); links to them point
at GitHub instead.
"""
from argparse import ArgumentParser
from collections import defaultdict
from dataclasses import dataclass, field
from html import escape
from pathlib import Path, PurePosixPath
import posixpath
import re
import subprocess
from urllib.parse import quote, unquote, urlsplit, urlunsplit

# Adapted from dipjyotimetia/distributed-systems/scripts/render-pages-docs.py.
from markdown_it import MarkdownIt
from markdown_it.token import Token

REPO = "https://github.com/dipjyotimetia/typhon"
RAW = "https://raw.githubusercontent.com/dipjyotimetia/typhon"
IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".avif", ".ico"}
SECTION_NAMES = {
    "": "Repository overview",
    "bench": "Benchmarks",
    "cmd": "Commands",
    "contracts": "Contracts",
    "deploy": "Deployment and demos",
    "docs": "Guides, architecture and ADRs",
    "docs/specs": "Design history",
    "examples": "Examples",
    "extensions": "Extensions",
    "proto": "Contract specifications",
}
# Files kept out of the published library: contributor and agent notes,
# CI templates, throwaway prototypes and the site's own build notes.
EXCLUDE_FILES = {"CLAUDE.md", "REVIEW.md", "site/README.md"}
EXCLUDE_PREFIXES = (".claude/", ".github/", "prototypes/")
# IDs used by the page shell on rendered documents. A Markdown heading with
# the same slug gets a numbered anchor instead (see Doc.__post_init__).
WRAPPER_IDS = frozenset({"main", "doc-outline"})
# Shown as "Start here" cards on the library index when they are published.
FEATURED = (
    ("docs/guide.md", "Guide", "Commands, scenario fields, verdicts, distributed runs and reports."),
    ("docs/how-typhon-is-built.md", "How it’s built", "How Claude Fable plans and reviews and Claude Opus implements, and the checks around them."),
    ("docs/demo-walkthrough.md", "Demo walkthrough", "Run the demo stack and read the reports it produces."),
    ("docs/reporting.md", "Reporting", "The console, end-of-run summary, HTML report, machine-readable output and Grafana."),
    ("docs/architecture.md", "Architecture", "How the controller, workers, adapters and reports fit together."),
    ("CHANGELOG.md", "Changelog", "What changed, with upgrade notes."),
)
BUILT_DOC = "docs/how-typhon-is-built.md"
# A small storm mark for the wordmark and favicon. Decorative: the text
# "Typhon" beside it is the accessible name.
MARK_PATHS = (
    '<path d="M16 3.5a12.5 12.5 0 1 0 12.5 12.5" />'
    '<path d="M16 8.5a7.5 7.5 0 1 0 7.5 7.5" />'
    '<path d="M28.5 16A12.5 12.5 0 0 0 16 3.5M23.5 16A7.5 7.5 0 0 0 16 8.5" opacity=".45" />'
    '<circle cx="16" cy="16" r="2.6" fill="currentColor" stroke="none" />'
)
MARK = (
    '<svg class="wordmark__mark" viewBox="0 0 32 32" width="28" height="28" aria-hidden="true" focusable="false" '
    'fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round">' + MARK_PATHS + '</svg>'
)
FAVICON = "data:image/svg+xml," + quote(
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32" fill="none" stroke="#065f55" '
    'stroke-width="3" stroke-linecap="round">'
    + MARK_PATHS.replace('fill="currentColor"', 'fill="#065f55"') + '</svg>', safe=""
)


def published(name: str) -> bool:
    return name not in EXCLUDE_FILES and not name.startswith(EXCLUDE_PREFIXES)


def section(source: str) -> str:
    if source.startswith("docs/specs/"):
        return "docs/specs"
    return source.split("/")[0] if "/" in source else ""


def section_id(key: str) -> str:
    return "lib-" + (slug(key.replace("/", " ")) if key else "overview")


def git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(root), *args])


def relative(origin: str, dest: str) -> str:
    return quote(posixpath.relpath(dest, posixpath.dirname(origin)), safe="/")


def heading_label(token: Token) -> str:
    return "".join(
        t.content if t.type in {"text", "code_inline", "image"} else " " if t.type == "softbreak" else ""
        for t in token.children or []
    ).strip()


def slug(label: str) -> str:
    # Match the common GitHub forms, including duplicate numbered anchors.
    return re.sub(r"[^\w -]", "", label.lower()).replace(" ", "-") or "section"


@dataclass
class Doc:
    source: str
    tokens: list[Token]
    output: str = field(init=False)
    title: str = field(init=False)
    anchors: set[str] = field(default_factory=set)
    outline: list[tuple[int, str, str]] = field(default_factory=list)

    def __post_init__(self) -> None:
        parts = PurePosixPath(self.source).with_suffix(".html").parts
        # Pages artifact tooling can omit dotfiles (including nested ones).
        # Give e.g. .claude/ a visible output path; keep its source name.
        self.output = "reference/" + "/".join("dot-" + p[1:] if p.startswith(".") else p for p in parts)
        self.title = PurePosixPath(self.source).stem.replace("-", " ")
        # Reserve wrapper IDs so a matching Markdown heading keeps the
        # published page accessible and cannot create a duplicate target.
        used = set(WRAPPER_IDS)
        first_title = True
        for i, token in enumerate(self.tokens):
            if token.type != "heading_open":
                continue
            label = heading_label(self.tokens[i + 1])
            level = int(token.tag[1:])
            key = slug(label)
            anchor, repeat = key, 1
            while anchor in used:
                anchor = f"{key}-{repeat}"
                repeat += 1
            used.add(anchor)
            token.attrSet("id", anchor)
            self.anchors.add(anchor)
            if level == 1 and first_title:
                if label:
                    self.title = label
                first_title = False
                # The same title is already visible in the page header.
                # Keep its original anchor for incoming Markdown links.
                token.hidden = self.tokens[i + 1].hidden = self.tokens[i + 2].hidden = True
                token.type, token.content = "html_block", f'<span class="doc-anchor" id="{escape(anchor)}"></span>'
                self.tokens[i + 1].type, self.tokens[i + 1].children = "text", []
                self.tokens[i + 1].content = ""
                self.tokens[i + 2].type, self.tokens[i + 2].content = "text", ""
            else:
                if level == 1:
                    token.tag = self.tokens[i + 2].tag = "h2"
                if level <= 3:
                    self.outline.append((level, anchor, label or "Section"))


class Library:
    def __init__(self, root: Path, revision: str, files: set[str]) -> None:
        self.root, self.revision, self.files = root, revision, files
        self.directories = {str(parent) for name in files for parent in PurePosixPath(name).parents}
        self.markdown = MarkdownIt("commonmark", {"html": False}).enable(["table", "strikethrough"])
        self.markdown.add_render_rule("fence", code_block(self.markdown.renderer.rules["fence"]))
        self.markdown.add_render_rule("code_block", code_block(self.markdown.renderer.rules["code_block"]))
        self.docs: dict[str, Doc] = {}
        for name in sorted(files):
            if not name.lower().endswith(".md") or not published(name):
                continue
            source = root / name
            if not source.is_file() or source.is_symlink() or not source.resolve().is_relative_to(root):
                raise ValueError(f"expected a regular tracked Markdown file: {name}")
            self.docs[name] = Doc(name, self.markdown.parse(source.read_text(encoding="utf-8-sig")))
        self.readmes = {posixpath.dirname(name) or ".": d for name, d in self.docs.items()
                        if posixpath.basename(name).lower() == "readme.md"}

    def github(self, path: str, query: str = "", frag: str = "") -> str:
        is_dir = path in self.directories
        target = f"{REPO}/{'tree' if is_dir else 'blob'}/{self.revision}/{quote(path if path != '.' else '', safe='/')}"
        return urlunsplit((*urlsplit(target)[:3], query, frag))

    def resolve(self, doc: Doc, href: str, *, image: bool = False) -> str:
        url = urlsplit(href)
        path = unquote(url.path)
        if url.scheme or url.netloc:
            if url.scheme == "https" and url.netloc == "github.com":
                m = re.fullmatch(r"/dipjyotimetia/typhon/(?:blob|tree)/main/(.*)", path)
                if not m:
                    return href
                target = posixpath.normpath(m.group(1))
            else:
                return href
        else:
            if path.startswith("/"):
                # A repository-root link must not escape the Pages project prefix.
                target = posixpath.normpath(path.lstrip("/"))
            else:
                target = posixpath.normpath(posixpath.join(posixpath.dirname(doc.source), path)) if path else doc.source
        if target == ".." or target.startswith("../"):
            return self.github(doc.source)
        if image and target in self.files and PurePosixPath(target).suffix.lower() in IMAGE_SUFFIXES:
            # Images remain at the same source revision. Do not serve
            # repository SVGs/attachments as same-origin executable pages.
            return f"{RAW}/{self.revision}/{quote(target, safe='/')}"
        candidate = self.docs.get(target) or self.readmes.get(target)
        frag = unquote(url.fragment)
        if candidate and (not frag or frag in candidate.anchors):
            dest = relative(doc.output, candidate.output)
            if target == doc.source and frag and not url.query:
                dest = ""
            return urlunsplit(("", "", dest, url.query, quote(frag, safe="-_")))
        # Code, downloads, and fragments not on the rendered page retain a
        # source link instead of pointing to a nonexistent Pages URL.
        return self.github(target, url.query, url.fragment)

    def render_doc(self, doc: Doc) -> str:
        transformed = []
        for token in doc.tokens:
            for part in token.children or []:
                if part.type in {"link_open", "image"}:
                    key = "src" if part.type == "image" else "href"
                    if original := part.attrGet(key):
                        part.attrSet(key, self.resolve(doc, original, image=key == "src"))
                    if key == "src":
                        part.attrSet("loading", "lazy")
                        part.attrSet("referrerpolicy", "no-referrer")
            if token.type == "table_open":
                transformed.append(Token("html_block", "", 0, content='<div class="doc-table" role="region" aria-label="Scrollable table" tabindex="0">'))
            transformed.append(token)
            if token.type == "table_close":
                transformed.append(Token("html_block", "", 0, content="</div>"))
        body = self.markdown.renderer.render(transformed, self.markdown.options, {})
        toc = "".join(
            f'<li class="toc-{level}"><a href="#{quote(anchor, safe="-_")}">{escape(label)}</a></li>'
            for level, anchor, label in doc.outline
        )
        # Wide screens show the sticky sidebar, narrow ones the collapsible
        # outline; docs.css shows exactly one of them.
        sidebar = f'<nav class="doc-sidebar" aria-label="On this page"><p class="doc-sidebar__title">On this page</p><ol>{toc}</ol></nav>' if toc else ""
        nav = f'<details class="doc-toc" id="doc-outline"><summary>On this page</summary><ol>{toc}</ol></details>' if toc else ""
        key = section(doc.source)
        label = SECTION_NAMES.get(key, key)
        index = relative(doc.output, "reference/index.html")
        crumbs = (f'<li><a href="{index}">Docs</a></li>'
                  f'<li><a href="{index}#{section_id(key)}">{escape(label)}</a></li>'
                  f'<li aria-current="page">{escape(doc.title)}</li>')
        return self.shell(doc.output, doc.title, f'''
<nav class="breadcrumb" aria-label="Breadcrumb"><ol>{crumbs}</ol></nav>
<div class="doc-layout{"" if toc else " doc-layout--single"}">
{sidebar}
<div class="doc-content">
<header class="doc-head">
  <p class="kicker">{escape(label)}</p>
  <h1>{escape(doc.title)}</h1>
  <p class="doc-meta"><code>{escape(doc.source)}</code> <span aria-hidden="true">·</span> <a href="{escape(self.github(doc.source))}">View source on GitHub</a></p>
</header>
{nav}
<article class="doc-body">
{body}
</article>
</div>
</div>''', current="built" if doc.source == BUILT_DOC else "")

    def render_index(self) -> str:
        output = "reference/index.html"
        sections = defaultdict(list)
        for doc in self.docs.values():
            sections[section(doc.source)].append(
                f'<li class="library-card"><a href="{relative(output, doc.output)}">{escape(doc.title)}</a><small>{escape(doc.source)}</small></li>'
            )
        contents, jumps = [], []
        # Overview and guides first, design history last.
        for key in sorted(sections, key=lambda name: (name not in ("", "docs"), name == "docs/specs", name)):
            label, count = SECTION_NAMES.get(key, key), len(sections[key])
            jumps.append(f'<li><a href="#{section_id(key)}">{escape(label)} <span class="count">{count}</span></a></li>')
            contents.append(
                f'<section class="library-group" aria-labelledby="{section_id(key)}">'
                f'<h2 id="{section_id(key)}">{escape(label)} <span class="count">{count} {"file" if count == 1 else "files"}</span></h2>'
                f'<ul class="library-cards">{"".join(sections[key])}</ul></section>'
            )
        featured = "".join(
            f'<li class="feature-card"><a href="{relative(output, self.docs[source].output)}">{escape(name)}</a><p>{escape(blurb)}</p></li>'
            for source, name, blurb in FEATURED if source in self.docs
        )
        start = (f'<section class="library-start" aria-labelledby="start-here"><h2 id="start-here">Start here</h2>'
                 f'<ul class="feature-cards">{featured}</ul></section>') if featured else ""
        count = len(self.docs)
        return self.shell(output, "Markdown library", f'''
<nav class="breadcrumb" aria-label="Breadcrumb"><ol><li aria-current="page">Docs</li></ol></nav>
<header class="doc-head library-head">
  <p class="kicker">Documentation</p>
  <h1>Markdown library</h1>
  <p class="lede">{count} Markdown files: guides, deployment notes, contracts and ADRs, with the original design specs under Design history. New to Typhon? <a href="../index.html#quickstart">Run the localhost lab first</a>.</p>
</header>
{start}
<nav class="library-jump" aria-label="Library sections"><ol>{"".join(jumps)}</ol></nav>
{"".join(contents)}''', current="docs")

    def doc_link(self, page: str, source: str) -> str | None:
        return relative(page, self.docs[source].output) if source in self.docs else None

    def shell(self, page: str, title: str, content: str, *, current: str = "") -> str:
        home = relative(page, "index.html")
        library = relative(page, "reference/index.html")
        built = self.doc_link(page, BUILT_DOC)
        mark = f'<a class="wordmark" href="{home}">{MARK}<span>Typhon</span></a>'

        def item(href: str | None, label: str, name: str = "") -> str:
            if href is None:
                return ""
            here = ' aria-current="page"' if name and name == current else ""
            return f'<a href="{escape(href)}"{here}>{escape(label)}</a>'

        nav = "".join([
            item(home, "Home"),
            item(f"{home}#quickstart", "Quickstart"),
            item(library, "Docs", "docs"),
            item(built, "How it’s built", "built"),
            item(REPO, "GitHub"),
        ])
        footer_docs = "".join(f"<li>{link}</li>" for link in [
            item(library, "Markdown library"),
            item(self.doc_link(page, "docs/guide.md"), "Guide"),
            item(built, "How it’s built"),
            item(self.doc_link(page, "CHANGELOG.md"), "Changelog"),
        ] if link)
        stability = self.doc_link(page, "STABILITY.md")
        footer_project = "".join(f"<li>{link}</li>" for link in [
            item(REPO, "GitHub repository"),
            item(f"{REPO}/issues", "Issues"),
            item(self.github("LICENSE") if "LICENSE" in self.files else None, "Apache-2.0 licence"),
        ] if link)
        pre_release = (f'Typhon is pre-1.0; see the <a href="{stability}">stability policy</a>.'
                       if stability else "Typhon is pre-1.0.")
        commit = f"{REPO}/commit/{quote(self.revision, safe='')}"
        return f'''<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="light dark">
  <title>{escape(title)} | Typhon</title>
  <link rel="icon" href="{escape(FAVICON)}">
  <link rel="stylesheet" href="{relative(page, "site.css")}">
  <link rel="stylesheet" href="{relative(page, "docs.css")}">
</head>
<body class="reference-page">
<a class="skip" href="#main">Skip to content</a>
<header class="nav">
  <div class="container nav__inner">
    {mark}
    <nav class="site-nav" aria-label="Main">
      {nav}
    </nav>
  </div>
</header>
<main id="main" class="container reference" tabindex="-1">
{content}
</main>
<footer class="site-footer">
  <div class="container site-footer__grid">
    <div class="site-footer__about">
      {mark}
      <p>Open-source load and journey testing. Apache-2.0 licensed. {pre_release}</p>
      <p class="site-footer__revision">Built from revision <a href="{escape(commit)}"><code>{escape(self.revision[:12])}</code></a></p>
    </div>
    <nav aria-label="Documentation"><p class="site-footer__title">Documentation</p><ul>{footer_docs}</ul></nav>
    <nav aria-label="Project"><p class="site-footer__title">Project</p><ul>{footer_project}</ul></nav>
  </div>
</footer>
</body>
</html>
'''

    def write(self, destination: Path) -> None:
        outputs = {doc.output for doc in self.docs.values()}
        if len(outputs) != len(self.docs) or "reference/index.html" in outputs:
            raise ValueError("Markdown filenames collide with generated Pages URLs")
        for doc in self.docs.values():
            page = destination / doc.output
            page.parent.mkdir(parents=True, exist_ok=True)
            page.write_text(self.render_doc(doc), encoding="utf-8")
        (destination / "reference/index.html").write_text(self.render_index(), encoding="utf-8")


def code_block(default):
    """Wrap a rendered code block so it can scroll by keyboard and show its language."""
    def render(self, tokens, idx, options, env):
        html = default(tokens, idx, options, env).replace("<pre>", '<pre tabindex="0">', 1)
        info = tokens[idx].info.strip().split(maxsplit=1)
        lang = f'<span class="code-lang">{escape(info[0])}</span>' if info else ""
        return f'<div class="code-block">{lang}{html}</div>\n'
    return render


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="assembled Pages site (contains assets/)")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parent.parent)
    args = parser.parse_args()
    root = args.repo_root.resolve()
    files = set(git(root, "ls-files", "-z").decode("utf-8").rstrip("\0").split("\0"))
    revision = git(root, "rev-parse", "HEAD").decode().strip()
    library = Library(root, revision, files)
    library.write(args.destination)
    print(f"Rendered {len(library.docs)} tracked Markdown files to the Pages library.")


if __name__ == "__main__":
    main()
