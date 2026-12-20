# Typhon GitHub Pages

After this workflow is merged, set the repository’s **Settings → Pages →
Build and deployment → Source** to **GitHub Actions**. Run **Typhon
documentation** from `main` to publish the first deployment. Pull requests
build and verify the site without Pages write permissions. Once enabled,
pushes to `main` deploy automatically. Add the published URL to the
repository’s About section after verifying it.

Preview from the repository root, using the Go version in `go.mod`:

```bash
work=$(mktemp -d)
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install --require-hashes -r scripts/pages-requirements.txt
go build -o "$work/typhon" ./cmd/typhon
scripts/build-pages.sh "$work/venv/bin/python" "$work/typhon" "$work/typhon-site"
python3 -m http.server --bind 127.0.0.1 --directory "$work" 8000
```

Open `http://127.0.0.1:8000/typhon-site/` so Pages prefix behavior is exercised.
The site build renders tracked Markdown from the repository (except
contributor and agent notes: CLAUDE.md, REVIEW.md, `.claude/`, `.github/`,
`prototypes/`, and this README), verifies relative
paths and fragments, and generates two HTML reports from fresh loopback
tests. Raw run directories stay in temporary storage. Add
`--smoke-quickstart` to the site build to run the documented quickstart as CI
does: it starts `typhon mock-server` on 127.0.0.1:8080, runs the unmodified
`typhon init` starter against it and expects exit 0 (or exit 2 when
`p99_scheduler_lag` is the only failed validity signal, as on a busy shared
runner), so port 8080 must be free. Stop the preview server and remove the temporary directory when done.
