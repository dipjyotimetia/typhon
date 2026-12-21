#!/usr/bin/env python3
"""Exercise the Markdown library build with a disposable Git repository."""
from pathlib import Path
from subprocess import run
from tempfile import TemporaryDirectory
import sys
import unittest

SCRIPTS = Path(__file__).resolve().parent


class RendererTest(unittest.TestCase):
    def test_rendered_inventory_and_routes(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            root.mkdir()
            docs = {
                "README.md": """# Typhon guide

[relative](docs/Getting%20Started.md#repeat-1)
[project URL](https://github.com/dipjyotimetia/typhon/blob/main/docs/Getting%20Started.md#repeat)
[source fragment](docs/Getting%20Started.md#L2)
[directory](/docs/)
[script](demo.sh)
![topology](figures/picture.png)
[heading](#typhon-guide)
[ignore filesystem-only items](untracked.md)

| A | B |
| - | - |
| one | two |

<section id="raw-section">Shown as text</section>

```mermaid
flowchart LR
  A --> B
```
""",
                "docs/Getting Started.md": "# Getting started\n\n## Repeat\n\n## Repeat\n\n[back](../README.md)\n",
                "docs/README.md": "# Design notes\n",
                ".claude/CLAUDE.md": "# Agent notes\n",
                "docs/specs/SPEC-01.md": "# Spec one\n",
                "figures/picture.png": "fixture only",
                "demo.sh": "#!/bin/sh\n",
            }
            for name, body in docs.items():
                p = root / name
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(body, encoding="utf-8")
            self.git(root, "init", "-q")
            self.git(root, "add", ".")
            self.git(root, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
            (root / "untracked.md").write_text("# Do not publish", encoding="utf-8")
            output = Path(tmp) / "_site"
            output.mkdir()
            (output / "site.css").touch()
            (output / "docs.css").touch()
            (output / "index.html").write_text('<a id="quickstart" href="reference/index.html">Docs</a>', encoding="utf-8")
            run([sys.executable, str(SCRIPTS / "render-pages-docs.py"), str(output), "--repo-root", str(root)],
                check=True, capture_output=True, text=True)
            run([sys.executable, str(SCRIPTS / "check-pages.py"), str(output)], check=True, capture_output=True, text=True)

            ref = output / "reference"
            self.assertEqual(len(list(ref.rglob("*.html"))), 5)  # four docs, one index
            self.assertFalse((ref / "dot-claude").exists())
            self.assertIn("Design history", (ref / "index.html").read_text())
            self.assertFalse((ref / "untracked.html").exists())
            self.assertTrue(all(not part.startswith(".") for file in ref.rglob("*.html") for part in file.relative_to(ref).parts))
            main = (ref / "README.html").read_text()
            self.assertIn('href="docs/Getting%20Started.html#repeat-1"', main)
            self.assertIn('href="docs/Getting%20Started.html#repeat"', main)
            self.assertIn('Getting%20Started.md#L2"', main)
            self.assertIn('href="docs/README.html"', main)
            self.assertIn('/demo.sh"', main)
            self.assertIn('raw.githubusercontent.com/dipjyotimetia/typhon/', main)
            self.assertIn('href="#typhon-guide"', main)
            self.assertIn('<table>', main)
            self.assertIn('&lt;section', main)
            self.assertNotIn('<section id="raw-section">', main)
            self.assertIn('class="language-mermaid"', main)
            self.assertIn('href="../README.html"', (ref / "docs/Getting Started.html").read_text())
            self.assertEqual((ref / "index.html").read_text().count("<small>"), 4)

            # Shared shell: both stylesheets, breadcrumb back to the library
            # section, sidebar and collapsible outline, no scripts.
            started = (ref / "docs/Getting Started.html").read_text()
            self.assertIn('href="../../docs.css"', started)
            self.assertIn('href="../index.html#lib-docs"', started)
            self.assertIn('class="doc-sidebar"', started)
            self.assertIn('id="doc-outline"', started)
            self.assertIn('<pre tabindex="0"><code class="language-mermaid">', main)
            self.assertIn('<span class="code-lang">mermaid</span>', main)
            self.assertNotIn("<script", main + started)
            # The nav links to the build page only when it is in the library.
            self.assertNotIn("how-typhon-is-built", main)

    def test_reserved_wrapper_ids(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            (root / "docs").mkdir(parents=True)
            (root / "docs/how-typhon-is-built.md").write_text("# Built\n\n## Main\n\n## Doc outline\n", encoding="utf-8")
            self.git(root, "init", "-q")
            self.git(root, "add", ".")
            self.git(root, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
            output = Path(tmp) / "_site"
            output.mkdir()
            (output / "site.css").touch()
            (output / "docs.css").touch()
            (output / "index.html").write_text('<a id="quickstart" href="reference/index.html">Docs</a>', encoding="utf-8")
            run([sys.executable, str(SCRIPTS / "render-pages-docs.py"), str(output), "--repo-root", str(root)],
                check=True, capture_output=True, text=True)
            run([sys.executable, str(SCRIPTS / "check-pages.py"), str(output)], check=True, capture_output=True, text=True)
            page = (output / "reference/docs/how-typhon-is-built.html").read_text()
            self.assertIn('id="main-1"', page)
            self.assertIn('id="doc-outline-1"', page)
            self.assertIn('href="how-typhon-is-built.html" aria-current="page"', page)

    @staticmethod
    def git(root, *args):
        return run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True)


if __name__ == "__main__":
    unittest.main()
